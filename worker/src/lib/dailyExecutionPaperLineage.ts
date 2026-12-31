import type { Bindings } from '../types'
import { paperAccountId } from './paperExecutionScope'
import { writeEvidenceArtifact, type EvidenceArtifactManifest } from './artifactLifecycle'
import {
  activeDataDomains, databaseForDataDomain, MULTI_D1_STRICT_ROUTING_READY, shadowDatabaseForDataDomain,
} from './dataDomainRegistry'
import {
  freezeFlowRouting,
  routedQueryFirst,
  type DualSqlSpec,
  type FlowRoutingContext,
} from './pgNativeRouting'

export const DAILY_EXECUTION_PAPER_LINEAGE_SCHEMA_VERSION = 'daily-execution-paper-lineage-v1'

export const EXECUTION_LINEAGE_INTENTS_COUNT_SQL: DualSqlSpec = {
  id: 'exec.lineage.intents_count',
  d1Sql: 'SELECT COUNT(*) count FROM broker_execution_intents WHERE trade_date=?',
  pgSql: 'SELECT COUNT(*) AS count FROM execution.broker_execution_intents WHERE trade_date = $1',
}

export const EXECUTION_LINEAGE_EVENTS_COUNT_SQL: DualSqlSpec = {
  id: 'exec.lineage.events_count',
  d1Sql: `
      SELECT COUNT(*) count
        FROM broker_execution_events
       WHERE date(event_time)=date(?) OR date(received_at)=date(?)
    `,
  pgSql:
    'SELECT COUNT(*) AS count FROM execution.broker_execution_events ' +
    'WHERE sv_compat.sqlite_date(event_time) = sv_compat.sqlite_date($1::text) ' +
    'OR sv_compat.sqlite_date(received_at) = sv_compat.sqlite_date($2::text)',
}

type CountResult = { count: number | string | null }

async function countExecutionRows(
  db: D1Database | undefined,
  sql: DualSqlSpec,
  routing: FlowRoutingContext,
  ...binds: unknown[]
): Promise<number | null> {
  if (!db && routing.getEngine('execution') !== 'pg') return null
  try {
    const row = await routedQueryFirst<CountResult>({
      domain: 'execution',
      db: db as D1Database,
      routing,
      sql,
      params: binds,
    })
    return Math.max(0, Number(row?.count ?? 0))
  } catch (error) {
    if (/no such table/i.test(String(error))) return null
    throw error
  }
}

async function countRows(db: D1Database | undefined, sql: string, ...binds: unknown[]): Promise<number | null> {
  if (!db) return null
  try {
    const row = await db.prepare(sql).bind(...binds).first<CountResult>()
    return Math.max(0, Number(row?.count ?? 0))
  } catch (error) {
    if (/no such table/i.test(String(error))) return null
    throw error
  }
}

async function paperSnapshot(db: D1Database, businessDate: string): Promise<Record<string, unknown> | null> {
  return db.prepare(`
    SELECT account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at
      FROM paper_daily_snapshots
     WHERE date=? AND account_id=?
     ORDER BY account_id
     LIMIT 1
  `).bind(businessDate, paperAccountId()).first<Record<string, unknown>>()
}

export interface DailyExecutionPaperClosureResult {
  execution: EvidenceArtifactManifest
  paper: EvidenceArtifactManifest
  activity_status: 'activity' | 'no_activity'
}

export async function writeDailyExecutionPaperClosureArtifacts(
  env: Bindings,
  businessDate: string,
  flowRouting?: FlowRoutingContext,
): Promise<DailyExecutionPaperClosureResult> {
  const executionRouting = flowRouting ?? await freezeFlowRouting(env, ['execution'])
  const activeDomains = [...activeDataDomains(env)].sort()
  const executionDb = shadowDatabaseForDataDomain(env, 'execution') ?? undefined
  const paperDb = shadowDatabaseForDataDomain(env, 'paper') ?? undefined
  const canonicalPaperDb = databaseForDataDomain(env, 'paper')
  const [
    splitBrokerIntents,
    splitBrokerEvents,
    splitPaperOrders,
    splitPaperEvents,
    snapshot,
  ] = await Promise.all([
    countExecutionRows(executionDb, EXECUTION_LINEAGE_INTENTS_COUNT_SQL, executionRouting, businessDate),
    countExecutionRows(executionDb, EXECUTION_LINEAGE_EVENTS_COUNT_SQL, executionRouting, businessDate, businessDate),
    countRows(paperDb, 'SELECT COUNT(*) count FROM paper_orders WHERE date(created_at)=date(?)', businessDate),
    countRows(paperDb, 'SELECT COUNT(*) count FROM paper_execution_events WHERE trade_date=?', businessDate),
    paperSnapshot(canonicalPaperDb, businessDate),
  ])
  // The legacy DB is a frozen rollback copy that receives no post-cutover
  // writes; its counts are no longer read and stay null in the payload.
  const legacyBrokerIntents = null
  const legacyBrokerEvents = null
  const legacyPaperOrders = null
  const legacyPaperEvents = null

  const executionRows = (splitBrokerIntents ?? 0) + (splitBrokerEvents ?? 0)
  const paperRows = (splitPaperOrders ?? 0) + (splitPaperEvents ?? 0)
  const activityStatus = executionRows + paperRows > 0 ? 'activity' : 'no_activity'
  const routing = {
    active_domains: activeDomains,
    strict_requested: String(env.MULTI_D1_STRICT ?? '').toLowerCase() === 'true',
    strict_routing_ready: MULTI_D1_STRICT_ROUTING_READY,
    execution_target_schema_available: splitBrokerIntents != null && splitBrokerEvents != null,
    paper_target_schema_available: splitPaperOrders != null && splitPaperEvents != null,
  }

  const executionProducerRunId = `daily-execution-closure:${businessDate}`
  const execution = await writeEvidenceArtifact(env, {
    domain: 'execution_daily_closure',
    businessDate,
    producerRunId: executionProducerRunId,
    canonicalRunId: executionProducerRunId,
    retentionClass: 'canonical_execution',
    schemaVersion: DAILY_EXECUTION_PAPER_LINEAGE_SCHEMA_VERSION,
    rowCount: executionRows,
    payload: {
      business_date: businessDate,
      closure_kind: 'daily_execution_lineage',
      activity_status: activityStatus,
      legacy: { broker_intents: legacyBrokerIntents, broker_events: legacyBrokerEvents },
      split_shadow: { broker_intents: splitBrokerIntents, broker_events: splitBrokerEvents },
      routing,
      real_order_effect: 'none',
    },
    metadata: { closure_kind: 'daily_execution_lineage', activity_status: activityStatus },
  })

  const paperProducerRunId = `daily-paper-shadow-closure:${businessDate}`
  const paper = await writeEvidenceArtifact(env, {
    domain: 'paper_daily_closure',
    businessDate,
    producerRunId: paperProducerRunId,
    canonicalRunId: paperProducerRunId,
    retentionClass: 'paper_shadow',
    schemaVersion: DAILY_EXECUTION_PAPER_LINEAGE_SCHEMA_VERSION,
    rowCount: paperRows + (snapshot ? 1 : 0),
    payload: {
      business_date: businessDate,
      closure_kind: 'daily_paper_shadow_lineage',
      activity_status: activityStatus,
      legacy: { paper_orders: legacyPaperOrders, paper_execution_events: legacyPaperEvents, snapshot },
      split_shadow: { paper_orders: splitPaperOrders, paper_execution_events: splitPaperEvents },
      routing,
      real_order_effect: 'none',
    },
    metadata: { closure_kind: 'daily_paper_shadow_lineage', activity_status: activityStatus },
  })

  return { execution, paper, activity_status: activityStatus }
}

export async function ensureDailyExecutionPaperClosureArtifacts(
  env: Bindings,
  businessDate: string,
  flowRouting?: FlowRoutingContext,
): Promise<{ status: 'reused' | 'written'; business_date: string; execution_ready: boolean; paper_ready: boolean }> {
  const executionRouting = flowRouting ?? await freezeFlowRouting(env, ['execution'])
  const canonicalPaperDb = databaseForDataDomain(env, 'paper')
  const snapshot = await canonicalPaperDb.prepare(`
    SELECT COUNT(*) count FROM paper_daily_snapshots WHERE date=? AND account_id=?
  `).bind(businessDate, paperAccountId()).first<CountResult>()
  if (Number(snapshot?.count ?? 0) < 1) throw new Error(`daily_paper_snapshot_not_ready:${businessDate}`)

  // run_artifacts is Ops-owned; writeEvidenceArtifact writes the closures there.
  const existing = await databaseForDataDomain(env, 'ops').prepare(`
    SELECT domain, status, checksum_verified_at,
           ROW_NUMBER() OVER (PARTITION BY domain ORDER BY created_at DESC, artifact_id DESC) ordinal
      FROM run_artifacts
     WHERE business_date=?
       AND domain IN ('execution_daily_closure','paper_daily_closure')
  `).bind(businessDate).all<{
    domain: string
    status: string
    checksum_verified_at: string | null
    ordinal: number
  }>()
  const readyDomains = new Set((existing.results ?? [])
    .filter((row) => Number(row.ordinal) === 1 && row.status === 'ready' && Boolean(row.checksum_verified_at))
    .map((row) => row.domain))
  const executionReady = readyDomains.has('execution_daily_closure')
  const paperReady = readyDomains.has('paper_daily_closure')
  if (executionReady && paperReady) {
    return { status: 'reused', business_date: businessDate, execution_ready: true, paper_ready: true }
  }

  await writeDailyExecutionPaperClosureArtifacts(env, businessDate, executionRouting)
  return { status: 'written', business_date: businessDate, execution_ready: true, paper_ready: true }
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants for the 5 remaining pending
// queries (2 execution queries already `migrated_verified` via P0; additive only, D1 runtime untouched).
export const DAILY_LINEAGE_PAPER_SNAPSHOT_PG_SQL =
  'SELECT account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at ' +
  'FROM paper.paper_daily_snapshots WHERE date = $1 AND account_id = $2 ORDER BY account_id ASC, id ASC LIMIT 1'

export const DAILY_LINEAGE_PAPER_ORDERS_COUNT_PG_SQL =
  'SELECT COUNT(*) AS count FROM paper.paper_orders ' +
  'WHERE sv_compat.sqlite_date(created_at) = sv_compat.sqlite_date($1::text)'

export const DAILY_LINEAGE_PAPER_EVENTS_COUNT_PG_SQL =
  'SELECT COUNT(*) AS count FROM paper.paper_execution_events WHERE trade_date = $1'

export const DAILY_LINEAGE_PAPER_SNAPSHOT_COUNT_PG_SQL =
  'SELECT COUNT(*) AS count FROM paper.paper_daily_snapshots WHERE date = $1 AND account_id = $2'

export const DAILY_LINEAGE_OPS_CLOSURE_ARTIFACTS_PG_SQL =
  'SELECT domain, status, checksum_verified_at, ' +
  'ROW_NUMBER() OVER (PARTITION BY domain ORDER BY created_at DESC, artifact_id DESC)::bigint AS ordinal ' +
  'FROM ops.run_artifacts ' +
  "WHERE business_date = $1 AND domain IN ('execution_daily_closure', 'paper_daily_closure') " +
  'ORDER BY domain ASC, created_at DESC, artifact_id DESC'
