import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { twToday } from './dateUtils'

/** Post-midnight native L4 bookkeeping belongs to the original pipeline date. */
export async function resolveActive8DailyBusinessDate(
  env: Bindings, task: string, requestedDate?: string,
): Promise<string | undefined> {
  if (requestedDate || task !== 'active8-oof-daily') return requestedDate
  const config = await env.KV.get('trading:config', 'json') as { l4Distribution?: unknown } | null
  if (config?.l4Distribution == null) return undefined
  // Keep the latest failed pipeline visible; never fall back to an older success.
  const row = await databaseForDataDomain(env, 'ops').prepare(`
    SELECT business_date FROM pipeline_stage_runs
     WHERE stage='pipeline_execution' AND business_date<=?
     ORDER BY business_date DESC LIMIT 1
  `).bind(twToday()).first<{ business_date: string }>()
  if (!row || !/^\d{4}-\d{2}-\d{2}$/.test(row.business_date)) {
    throw new Error('active8_daily_pipeline_business_date_missing')
  }
  return row.business_date
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL constants (D1 runtime untouched).
// PK (business_date, stage) makes business_date unique for stage='pipeline_execution'.
export const ACTIVE8_DAILY_BUSINESS_DATE_PG_SQL = {
  resolveActive8DailyBusinessDate: {
    statementKey: 'ops:read:61d8be0d1647233a',
    pgSql: `SELECT business_date
  FROM ops.pipeline_stage_runs
 WHERE stage = 'pipeline_execution'
   AND business_date <= $1
 ORDER BY business_date DESC NULLS LAST
 LIMIT 1`,
  },
} as const
