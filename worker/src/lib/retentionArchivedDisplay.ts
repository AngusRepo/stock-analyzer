import { loadMarketReleasedDateFloor, type MarketReleasedFloorDataset } from './learningReleasedDateFloor'
import { parseDailyRecommendationAuditPointer } from './screenerEvidenceResolver'

/**
 * F5 (Card #631 PR-1, Wei W-14 + C-1):
 * Route-layer archived-data detection and display helper.
 * Keeps `pendingBuyStore.ts` and `recommendationContext.ts` untouched (0 native identity changes -> reuse).
 */

export const ARCHIVED_STATUS_LABEL = '已封存' as const

export type ArchivedDisplayStatus = {
  archived: boolean
  status_label: typeof ARCHIVED_STATUS_LABEL | null
  archived_before_date: string | null
}

const DAILY_RECO_AUDIT_COLUMNS = [
  'alpha_context',
  'alpha_allocation',
  'ml_vote_summary',
  'score_components',
  'watch_points',
  'reason',
] as const

type DailyRecoAuditColumn = typeof DAILY_RECO_AUDIT_COLUMNS[number]

function isAuditJsonPointerString(raw: unknown, col: DailyRecoAuditColumn, date?: unknown, stockId?: unknown): boolean {
  if (typeof raw !== 'string') return false
  const trimmed = raw.trim()
  if (!trimmed.startsWith('{') || !trimmed.includes('archived_to_r2')) return false
  const expectedDate = typeof date === 'string' ? date : ''
  const expectedStockId = Number(stockId)
  if (expectedDate && Number.isFinite(expectedStockId)) {
    try {
      if (parseDailyRecommendationAuditPointer(trimmed, { date: expectedDate, stock_id: expectedStockId, blob_column: col })) {
        return true
      }
    } catch {
      // Fall through to generic archived_to_r2 pointer check so route display never throws.
    }
  }
  try {
    const parsed = JSON.parse(trimmed) as Record<string, unknown> | null
    return Boolean(parsed && typeof parsed === 'object' && parsed.archived_to_r2 === true)
  } catch {
    return false
  }
}

export type SanitizedDailyRecommendationAudit = {
  archived: boolean
  status_label: typeof ARCHIVED_STATUS_LABEL | null
  archived_columns: DailyRecoAuditColumn[]
  sanitized: Partial<Record<DailyRecoAuditColumn, string | null>>
}

/**
 * C-1 (F5): detect scrubbed audit-json pointer JSON across all 6 W-6 columns of a
 * `daily_recommendations` row so API routes (`/api/stocks/:id/ai-summary` and
 * `/api/recommendations/daily`) never display raw pointer JSON and emit `status_label: '已封存'`.
 */
export function sanitizeDailyRecommendationAuditFields(
  row: Record<string, any> | null | undefined,
): SanitizedDailyRecommendationAudit {
  if (!row || typeof row !== 'object') {
    return { archived: false, status_label: null, archived_columns: [], sanitized: {} }
  }
  const archivedColumns: DailyRecoAuditColumn[] = []
  const sanitized: Partial<Record<DailyRecoAuditColumn, string | null>> = {}
  for (const col of DAILY_RECO_AUDIT_COLUMNS) {
    if (!isAuditJsonPointerString(row[col], col, row.date, row.stock_id)) continue
    archivedColumns.push(col)
    if (col === 'reason') sanitized[col] = ARCHIVED_STATUS_LABEL
    else if (col === 'watch_points') sanitized[col] = '[]'
    else sanitized[col] = null
  }
  const archived = archivedColumns.length > 0
  return {
    archived,
    status_label: archived ? ARCHIVED_STATUS_LABEL : null,
    archived_columns: archivedColumns,
    sanitized,
  }
}

/**
 * W-14 (F5): check whether a requested date is below a Market MK-6a dataset's
 * `market_retention_releases_v1` released-date floor (covering index seek on `idx_market_release_dataset_v1`).
 */
export async function loadMarketDatasetArchiveStatus(
  marketDb: D1Database,
  datasetId: MarketReleasedFloorDataset,
  requestedDate: string | null | undefined,
): Promise<ArchivedDisplayStatus> {
  if (!requestedDate || !/^\d{4}-\d{2}-\d{2}$/.test(requestedDate)) {
    return { archived: false, status_label: null, archived_before_date: null }
  }
  const floor = await loadMarketReleasedDateFloor(marketDb, datasetId).catch(() => null)
  if (floor && requestedDate < floor) {
    return { archived: true, status_label: ARCHIVED_STATUS_LABEL, archived_before_date: floor }
  }
  return { archived: false, status_label: null, archived_before_date: floor }
}

/**
 * W-14 (F5): query the latest committed drain cutoff date for a policy/dataset from ops
 * `data_retention_runs` + `data_retention_run_items` (indexed by `idx_data_retention_runs_policy_date`
 * + PK `sqlite_autoindex_data_retention_run_items_1`). Returns null if never drained yet.
 */
export async function loadDrainedDatasetCutoffDate(
  opsDb: D1Database,
  policyId: string,
  datasetId: string,
): Promise<string | null> {
  const itemKey = `hot-drain:${datasetId}`
  try {
    const stmt = opsDb.prepare(`
      SELECT MAX(json_extract(i.evidence_json, '$.cutoff_date')) AS cutoff_date
        FROM data_retention_runs r
        JOIN data_retention_run_items i
          ON i.run_id = r.run_id
         AND i.dataset_id = ?
       WHERE r.policy_id = ?
         AND r.deleted_rows > 0
         AND i.deleted_rows > 0
    `).bind(itemKey, policyId)
    const row = typeof stmt.first === 'function'
      ? await stmt.first<{ cutoff_date: string | null }>()
      : ((await stmt.all<{ cutoff_date: string | null }>()).results?.[0] ?? null)
    const cutoff = String(row?.cutoff_date ?? '').trim()
    return /^\d{4}-\d{2}-\d{2}$/.test(cutoff) ? cutoff : null
  } catch {
    return null
  }
}

export async function loadDrainedDatasetArchiveStatus(
  opsDb: D1Database,
  policyId: string,
  datasetId: string,
  requestedDate: string | null | undefined,
): Promise<ArchivedDisplayStatus> {
  const cutoff = await loadDrainedDatasetCutoffDate(opsDb, policyId, datasetId)
  if (!cutoff) return { archived: false, status_label: null, archived_before_date: null }
  if (requestedDate && /^\d{4}-\d{2}-\d{2}$/.test(requestedDate) && requestedDate < cutoff) {
    return { archived: true, status_label: ARCHIVED_STATUS_LABEL, archived_before_date: cutoff }
  }
  return { archived: false, status_label: null, archived_before_date: cutoff }
}

/**
 * W-14 / P-1 (F5): inspect returned `pending_buy_items` IDs in paper D1 by PK seek
 * to detect P-1 scrubbed `watch_points_json` / `debate_turns_json` pointers without modifying
 * native identity file `pendingBuyStore.ts`.
 */
export async function loadArchivedPendingBuyItemIds(
  paperDb: D1Database,
  itemIds: readonly number[],
): Promise<Set<number>> {
  const cleanIds = [...new Set(itemIds.filter((id) => Number.isInteger(id) && id > 0))].slice(0, 90)
  if (!cleanIds.length) return new Set()
  const placeholders = cleanIds.map(() => '?').join(',')
  try {
    const res = await paperDb.prepare(`
      SELECT id
        FROM pending_buy_items
       WHERE id IN (${placeholders})
         AND (COALESCE(watch_points_json, '') LIKE '%"archived_to_r2":true%'
           OR COALESCE(debate_turns_json, '') LIKE '%"archived_to_r2":true%')
    `).bind(...cleanIds).all<{ id: number }>()
    return new Set((res.results ?? []).map((row) => Number(row.id)))
  } catch {
    return new Set()
  }
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL constants & builder (D1 runtime untouched).
export function buildLoadArchivedPendingBuyItemIdsPgSql(itemCount: number): string {
  if (!Number.isSafeInteger(itemCount) || itemCount < 1 || itemCount > 90) {
    throw new Error(`retention_archived_pending_buy_item_count_invalid:${itemCount}`)
  }
  const placeholders = Array.from({ length: itemCount }, (_, index) => `$${index + 1}`).join(', ')
  return `SELECT id
  FROM paper.pending_buy_items
 WHERE id IN (${placeholders})
   AND (COALESCE(watch_points_json, '') ILIKE '%"archived_to_r2":true%'
     OR COALESCE(debate_turns_json, '') ILIKE '%"archived_to_r2":true%')`
}

export const RETENTION_ARCHIVED_DISPLAY_PG_SQL = {
  loadDrainedDatasetCutoffDate: {
    statementKey: 'ops:read:b0ccb0636efe88e5',
    pgSql: `SELECT MAX(sv_compat.json_extract(i.evidence_json, '$.cutoff_date')) AS cutoff_date
  FROM ops.data_retention_runs AS r
  JOIN ops.data_retention_run_items AS i
    ON i.run_id = r.run_id
   AND i.dataset_id = $1
 WHERE r.policy_id = $2
   AND r.deleted_rows > 0
   AND i.deleted_rows > 0`,
  },
} as const
