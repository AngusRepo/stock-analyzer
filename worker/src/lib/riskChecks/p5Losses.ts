import { paperAccountId, paperExecutionNow } from '../paperExecutionScope'
import { estimateSellOrderRealizedPnl, parseSellOrderNote } from '../paperOrderAccounting'
import { getPrevTradingDay } from '../paperMarketData'
import { sellReceiptExitCategory } from '../paperExitAttribution'
import type { LegacyLayerDeps, LegacyLayerResult } from '../riskTypes'
import { failClosedRiskCheck } from './failClosed'

export interface P5LossGuardPolicy {
  lookbackSessions:number; releaseAfterSessions:number; channel:'stopouts'|'net_pnl';
  minimumLossValue:number; minimumClosedTrades:number; maximumClosedTrades:number; scale:number;
}
export function evaluateBoundedLosses(rows:any[],held:Array<{symbol:string;entry_date:string}>,sessions:string[],policy:P5LossGuardPolicy) {
  if(!Number.isSafeInteger(policy.lookbackSessions) || policy.lookbackSessions<1 || policy.lookbackSessions>60
    || !Number.isSafeInteger(policy.releaseAfterSessions) || policy.releaseAfterSessions<1 || policy.releaseAfterSessions>policy.lookbackSessions
    || !Number.isSafeInteger(policy.minimumClosedTrades) || policy.minimumClosedTrades<3
    || !Number.isSafeInteger(policy.maximumClosedTrades) || policy.maximumClosedTrades<policy.minimumClosedTrades || policy.maximumClosedTrades>100
    || !Number.isFinite(policy.scale) || policy.scale<=0 || policy.scale>1
    || !Number.isFinite(policy.minimumLossValue) || policy.minimumLossValue<0
    || !['stopouts','net_pnl'].includes(policy.channel)) throw new Error('p5_window_policy_invalid')
  const allowed=new Set(sessions.slice(0,policy.lookbackSessions)),groups=new Map<string,{pnl:number;date:string;stopout:boolean}>()
  for(const row of rows) {
    const note=parseSellOrderNote(row.note),entryDate=String(note.entry_date ?? '')
    const millis=Date.parse(String(row.created_at).replace(' ','T')+'Z')
    const date=Number.isFinite(millis)?new Date(millis+8*3600000).toISOString().slice(0,10):''
    if(!date || !/^\d{4}-\d{2}-\d{2}$/.test(entryDate)
      || held.some(h=>h.symbol===row.symbol && h.entry_date===entryDate)) continue
    const pnl=estimateSellOrderRealizedPnl(row);if(pnl==null) continue
    const key=`${row.symbol}:${entryDate}`,previous=groups.get(key)
    groups.set(key,{pnl:(previous?.pnl??0)+pnl,date:previous && previous.date>date?previous.date:date,
      stopout:previous?.stopout===true || ['hard_stop','structural_stop'].includes(sellReceiptExitCategory(note))})
  }
  const closed=[...groups.values()].filter(t=>allowed.has(t.date)).sort((a,b)=>b.date.localeCompare(a.date))
    .filter(t=>policy.channel==='net_pnl' || t.stopout).slice(0,policy.maximumClosedTrades)
  const losses=closed.filter(t=>t.pnl < -policy.minimumLossValue)
  const age=losses.length ? sessions.indexOf(losses[0].date) : -1
  const netPnl=closed.reduce((n,t)=>n+t.pnl,0)
  return {triggered:closed.length>=policy.minimumClosedTrades && losses.length>=3 && age>=0 && age<policy.releaseAfterSessions
      && (policy.channel==='stopouts' || netPnl < -policy.minimumLossValue),
    total:closed.length,losses:losses.length,ageSessions:age,channel:policy.channel,netPnl}
}

export async function p5WindowSessions(
  core: D1Database,
  kv: KVNamespace | undefined,
  policy: P5LossGuardPolicy,
  nowMs: number,
): Promise<string[]> {
  const count = policy.lookbackSessions
  if (!Number.isSafeInteger(count) || count < 1 || count > 60) throw new Error('p5_window_policy_invalid')
  const sessions = [new Date(nowMs + 8 * 3600000).toISOString().slice(0, 10)]
  while (sessions.length < count) sessions.push(await getPrevTradingDay(core, kv, sessions.at(-1)!))
  return sessions
}

export async function loadP5WindowRows(
  db: D1Database,
  accountId: number,
  window: { sessions: string[] },
  bounds: { endAt?: string; maxSellId?: number },
): Promise<any[]> {
  const startAt = window.sessions.at(-1) + ' 00:00:00'
  const hasEnd = bounds.endAt !== undefined
  const hasMaxId = bounds.maxSellId !== undefined
  const endCol = hasEnd ? ', ? AS end_at' : ''
  const maxIdCol = hasMaxId ? ', ? AS max_sell_id' : ''
  const endCond = hasEnd ? ' AND o.created_at<b.end_at' : ''
  const maxIdCond = hasMaxId ? ' AND o.id<=b.max_sell_id' : ''
  const sql = `WITH bounds AS (
          SELECT ? AS account_id, ? AS start_at${endCol}${maxIdCol},
            COALESCE((SELECT MAX(cutoff_sell_id) FROM paper_p5_rearms_v1 WHERE account_id=?),0) AS cutoff
        ), recent AS (
          SELECT DISTINCT o.symbol,json_extract(CASE WHEN json_valid(o.note) THEN o.note ELSE '{}' END,'$.entry_date') AS entry_date
          FROM paper_orders o,bounds b WHERE o.account_id=b.account_id AND o.side='sell'
            AND o.created_at>=b.start_at${endCond}${maxIdCond} AND o.id>b.cutoff
        ) SELECT o.id,o.symbol,o.price,o.shares,o.commission,o.tax,o.note,o.created_at
        FROM paper_orders o,bounds b JOIN recent r ON r.symbol=o.symbol
          AND r.entry_date=json_extract(CASE WHEN json_valid(o.note) THEN o.note ELSE '{}' END,'$.entry_date')
        WHERE o.account_id=b.account_id AND o.side='sell'${endCond}${maxIdCond} AND o.id>b.cutoff
        ORDER BY o.id DESC LIMIT 1000`
  const params: unknown[] = [accountId, startAt]
  if (hasEnd) params.push(bounds.endAt)
  if (hasMaxId) params.push(bounds.maxSellId)
  params.push(accountId)
  const { results } = await db.prepare(sql).bind(...params).all<any>()
  return results ?? []
}

export async function loadP5Held(
  db: D1Database,
  accountId: number,
): Promise<Array<{ symbol: string; entry_date: string }>> {
  const { results } = await db.prepare('SELECT symbol,entry_date FROM paper_positions WHERE account_id=? AND shares>0')
    .bind(accountId).all<{ symbol: string; entry_date: string }>()
  return results ?? []
}

export async function checkP5Losses(
  db: D1Database,
  deps: LegacyLayerDeps,
  window: { policy: P5LossGuardPolicy; sessions: string[] },
  sellsBefore: string | null = null,
): Promise<LegacyLayerResult> {
  const { defaults } = deps
  // In session only sells before today's open count (riskChain accountRiskAsOf, UTC 'YYYY-MM-DD HH:MM:SS').
  // created_at has second resolution, so '<' against now + '.999' still includes this second's sells.
  const endAt = sellsBefore ?? new Date(paperExecutionNow()).toISOString().replace('T',' ').slice(0,19) + '.999'

  try {
    if (!window?.policy || !window?.sessions?.length) throw new Error('p5_loss_guard_missing')
    const rows = await loadP5WindowRows(db, paperAccountId(), window, { endAt })
    const held = await loadP5Held(db, paperAccountId())
    const evidence = evaluateBoundedLosses(rows, held, window.sessions, window.policy)
    if (rows.length === 1000) throw new Error('p5_window_coverage_limit')
    if (!evidence.triggered) return null
    return {
      ...defaults,
      maxPositionPct: defaults.maxPositionPct * window.policy.scale,
      reason: `P5 ${evidence.channel} ${evidence.losses}/${evidence.total} closed trades; age=${evidence.ageSessions} sessions; scale=${window.policy.scale}`,
    }
  } catch (e) {
    console.error('[CircuitBreaker] Layer5 check failed; fail closed:', e)
    return failClosedRiskCheck('P5', e, deps)
  }
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL builder & constant (additive only; D1 runtime untouched).
// `buildP5WindowRowsPgSql` parses `o.note` at most once per filtered row inside `scoped_sells AS MATERIALIZED`
// (SPEC PG001) across all 4 production combinations of `(hasEnd, hasMaxId)`.
export function buildP5WindowRowsPgSql(hasEnd: boolean, hasMaxId: boolean): string {
  let nextParam = 3
  const endCol = hasEnd ? `, $${nextParam}::text AS end_at` : ''
  if (hasEnd) nextParam += 1
  const maxIdCol = hasMaxId ? `, $${nextParam}::bigint AS max_sell_id` : ''
  if (hasMaxId) nextParam += 1
  const cutoffAcctParam = `$${nextParam}::bigint`
  const endCond = hasEnd ? ' AND o.created_at < b.end_at' : ''
  const maxIdCond = hasMaxId ? ' AND o.id <= b.max_sell_id' : ''
  return `WITH bounds AS (
    SELECT $1::bigint AS account_id, $2::text AS start_at${endCol}${maxIdCol},
      COALESCE((SELECT MAX(cutoff_sell_id) FROM paper.paper_p5_rearms_v1 WHERE account_id = ${cutoffAcctParam}), 0) AS cutoff
  ), scoped_sells AS MATERIALIZED (
    SELECT o.id, o.symbol, o.price, o.shares, o.commission, o.tax, o.note, o.created_at, b.start_at,
      CASE WHEN sv_compat.json_valid(o.note) THEN sv_compat.json_extract(o.note, '$.entry_date') ELSE NULL END AS entry_date
    FROM paper.paper_orders o
    CROSS JOIN bounds b
    WHERE o.account_id = b.account_id
      AND o.side = 'sell'${endCond}${maxIdCond}
      AND o.id > b.cutoff
  ), recent AS (
    SELECT DISTINCT s.symbol, s.entry_date
    FROM scoped_sells s
    WHERE s.created_at >= s.start_at
  )
  SELECT s.id, s.symbol, s.price, s.shares, s.commission, s.tax, s.note, s.created_at
  FROM scoped_sells s
  JOIN recent r ON r.symbol = s.symbol AND r.entry_date = s.entry_date
  ORDER BY s.id DESC
  LIMIT 1000`
}

export const PAPER_P5_HELD_POSITIONS_PG_SQL =
  'SELECT symbol, entry_date FROM paper.paper_positions WHERE account_id = $1 AND shares > 0'
