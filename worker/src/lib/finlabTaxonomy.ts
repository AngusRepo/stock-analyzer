import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'
import { auditRotcToListedDrift, type RotcToListedAuditReceipt } from './rotcToListedAudit'

export const FINLAB_TAXONOMY_OWNER = 'finlab_taxonomy_tags'
export const FINLAB_INDUSTRY_SOURCE = 'finlab.security_categories'
export const FINLAB_THEME_SOURCE = 'finlab.security_industry_themes'

export type FinLabTaxonomyType = 'industry' | 'industry_theme' | 'subindustry'

export interface FinLabTaxonomyOwnerAudit {
  owner: typeof FINLAB_TAXONOMY_OWNER
  industry_rows: number
  industry_symbols: number
  industry_duplicate_rows: number
  industry_theme_rows: number
  industry_theme_symbols: number
  subindustry_rows: number
  subindustry_symbols: number
  legacy_stock_tag_rows: number
  unexpected_finlab_rows: number
  latest_as_of_date: string | null
  status: 'ready' | 'blocked'
}

export async function auditFinLabTaxonomyOwner(env: Bindings): Promise<FinLabTaxonomyOwnerAudit> {
  const marketDb = databaseForDataDomain(env, 'market')
  const [canonical, legacy, unexpected] = await Promise.all([
    marketDb.prepare(`
      SELECT
        SUM(CASE WHEN tag_type='industry' THEN 1 ELSE 0 END) AS industry_rows,
        COUNT(DISTINCT CASE WHEN tag_type='industry' THEN symbol END) AS industry_symbols,
        SUM(CASE WHEN tag_type='industry_theme' THEN 1 ELSE 0 END) AS industry_theme_rows,
        COUNT(DISTINCT CASE WHEN tag_type='industry_theme' THEN symbol END) AS industry_theme_symbols,
        SUM(CASE WHEN tag_type='subindustry' THEN 1 ELSE 0 END) AS subindustry_rows,
        COUNT(DISTINCT CASE WHEN tag_type='subindustry' THEN symbol END) AS subindustry_symbols,
        MAX(as_of_date) AS latest_as_of_date
      FROM finlab_taxonomy_tags
      WHERE (tag_type='industry' AND source=?)
         OR (tag_type IN ('industry_theme','subindustry') AND source=?)
    `).bind(FINLAB_INDUSTRY_SOURCE, FINLAB_THEME_SOURCE).first<Record<string, unknown>>(),
    marketDb.prepare(`
      SELECT COUNT(*) AS total
      FROM stock_tags
    `).first<{ total: number }>(),
    marketDb.prepare(`
      SELECT COUNT(*) AS total
        FROM finlab_taxonomy_tags
       WHERE tag_type IN ('industry','industry_theme','subindustry')
         AND NOT (
           (tag_type='industry' AND source=?)
           OR (tag_type IN ('industry_theme','subindustry') AND source=?)
         )
    `).bind(FINLAB_INDUSTRY_SOURCE, FINLAB_THEME_SOURCE).first<{ total: number }>(),
  ])
  const result: FinLabTaxonomyOwnerAudit = {
    owner: FINLAB_TAXONOMY_OWNER,
    industry_rows: Number(canonical?.industry_rows ?? 0),
    industry_symbols: Number(canonical?.industry_symbols ?? 0),
    industry_duplicate_rows: Math.max(
      0,
      Number(canonical?.industry_rows ?? 0) - Number(canonical?.industry_symbols ?? 0),
    ),
    industry_theme_rows: Number(canonical?.industry_theme_rows ?? 0),
    industry_theme_symbols: Number(canonical?.industry_theme_symbols ?? 0),
    subindustry_rows: Number(canonical?.subindustry_rows ?? 0),
    subindustry_symbols: Number(canonical?.subindustry_symbols ?? 0),
    legacy_stock_tag_rows: Number(legacy?.total ?? 0),
    unexpected_finlab_rows: Number(unexpected?.total ?? 0),
    latest_as_of_date: canonical?.latest_as_of_date ? String(canonical.latest_as_of_date) : null,
    status: 'blocked',
  }
  result.status = (
    result.industry_symbols > 0
    && result.industry_duplicate_rows === 0
    && result.industry_theme_symbols > 0
    && result.subindustry_symbols > 0
    && result.legacy_stock_tag_rows === 0
    && result.unexpected_finlab_rows === 0
  ) ? 'ready' : 'blocked'
  return result
}

export async function loadPrimaryFinLabIndustries(
  env: Bindings,
): Promise<Map<string, string>> {
  const marketDb = databaseForDataDomain(env, 'market')
  const { results } = await marketDb.prepare(`
    SELECT symbol, tag
    FROM (
      SELECT symbol, tag,
             ROW_NUMBER() OVER (
               PARTITION BY symbol
               ORDER BY date(as_of_date) DESC, tag ASC
             ) AS rn
      FROM finlab_taxonomy_tags
      WHERE tag_type='industry' AND source=?
    )
    WHERE rn=1
    ORDER BY symbol
  `).bind(FINLAB_INDUSTRY_SOURCE).all<{ symbol: string; tag: string }>()
  return new Map((results ?? []).map((row) => [String(row.symbol), String(row.tag)]))
}

/** M6 + Card #938: once a weekly taxonomy refresh has written the owner, project it onto
 *  core stocks.sector and run the read-only ROTC-to-listed venue drift audit. */
export async function completeFinLabTaxonomyRefresh(
  env: Bindings,
  summary: string,
  opts: {
    runId?: string | null
    runDate?: string | null
    auditDeps?: Parameters<typeof auditRotcToListedDrift>[1] extends { deps?: infer D } ? D : never
  } = {},
): Promise<{
  status: 'success' | 'error'
  summary: string
  error?: string
  rotc_listed_audit?: RotcToListedAuditReceipt
}> {
  try {
    const projection = await syncFinLabIndustryProjection(env)
    const audit = await auditRotcToListedDrift(env, {
      runId: opts.runId ?? null,
      runDate: opts.runDate ?? null,
      rotcSymbols: projection.rotc_symbols,
      deps: opts.auditDeps,
    })
    const driftSuffix = audit.receipt.status === 'error'
      ? ' rotc_listed_drift=error'
      : audit.receipt.drift_count > 0
        ? ` rotc_listed_drift=${audit.receipt.drift_count} rotc_listed_symbols=${audit.receipt.symbols.slice(0, 20).map((item) => item.symbol).join(',')}`
        : ' rotc_listed_drift=0'
    return {
      status: 'success',
      summary: `${summary} projection canonical_symbols=${projection.canonical_symbols} `
        + `core_symbols=${projection.core_symbols} updated=${projection.updated} cleared=${projection.cleared}`
        + driftSuffix,
      rotc_listed_audit: audit.receipt,
    }
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    return { status: 'error', summary: `${summary} projection=failed`, error: `sector_projection_failed: ${message}` }
  }
}

export async function syncFinLabIndustryProjection(env: Bindings): Promise<{
  owner: typeof FINLAB_TAXONOMY_OWNER
  canonical_symbols: number
  core_symbols: number
  updated: number
  cleared: number
  rotc_symbols: string[]
}> {
  const canonical = await loadPrimaryFinLabIndustries(env)
  if (!canonical.size) throw new Error('finlab_taxonomy_owner_empty:industry')
  const coreDb = databaseForDataDomain(env, 'core')
  const { results } = await coreDb.prepare(
    'SELECT symbol, sector, listing_market, delisted_date FROM stocks ORDER BY symbol',
  ).all<{ symbol: string; sector: string | null; listing_market?: string | null; delisted_date?: string | null }>()
  const rows = results ?? []
  const changed = rows.filter((row) => {
    const next = canonical.get(String(row.symbol)) ?? null
    const current = String(row.sector ?? '').trim() || null
    return current !== next
  })
  const rotcSymbols = rows
    .filter((row) => String(row.listing_market ?? '').trim() === 'ROTC' && !String(row.delisted_date ?? '').trim())
    .map((row) => String(row.symbol).trim())
    .filter(Boolean)
    .sort()
  for (let offset = 0; offset < changed.length; offset += 80) {
    const slice = changed.slice(offset, offset + 80)
    await withDomainTransaction(
      coreDb,
      'core',
      [advisoryLock('core', 'core:stocks:screener_watchlist')],
      () => coreDb.batch(slice.map((row) =>
        coreDb.prepare(
          "UPDATE stocks SET sector=?, updated_at=datetime('now') WHERE symbol=?",
        ).bind(canonical.get(String(row.symbol)) ?? null, row.symbol),
      )),
      { onLockTimeout: 'retry' },
    )
  }
  if (changed.length) {
    await Promise.all([
      env.KV.delete('screener:sector-map'),
      env.KV.delete('screener:sector-map:v5-finlab'),
      env.KV.delete('screener:industry-map:v5-finlab'),
    ])
  }
  return {
    owner: FINLAB_TAXONOMY_OWNER,
    canonical_symbols: canonical.size,
    core_symbols: rows.length,
    updated: changed.length,
    cleared: changed.filter((row) => !canonical.has(String(row.symbol))).length,
    rotc_symbols: rotcSymbols,
  }
}

// PG-native SQL constants (Card #955 P2 Phase 1 — not wired into live execution)

export const AUDIT_FINLAB_TAXONOMY_CANONICAL_PG_SQL =
  "SELECT " +
  "SUM(CASE WHEN tag_type = 'industry' THEN 1 ELSE 0 END) AS industry_rows, " +
  "COUNT(DISTINCT CASE WHEN tag_type = 'industry' THEN symbol END) AS industry_symbols, " +
  "SUM(CASE WHEN tag_type = 'industry_theme' THEN 1 ELSE 0 END) AS industry_theme_rows, " +
  "COUNT(DISTINCT CASE WHEN tag_type = 'industry_theme' THEN symbol END) AS industry_theme_symbols, " +
  "SUM(CASE WHEN tag_type = 'subindustry' THEN 1 ELSE 0 END) AS subindustry_rows, " +
  "COUNT(DISTINCT CASE WHEN tag_type = 'subindustry' THEN symbol END) AS subindustry_symbols, " +
  "MAX(as_of_date) AS latest_as_of_date " +
  "FROM market.finlab_taxonomy_tags " +
  "WHERE (tag_type = 'industry' AND source = $1) " +
  "OR (tag_type IN ('industry_theme', 'subindustry') AND source = $2)"

export const AUDIT_FINLAB_TAXONOMY_LEGACY_TAGS_PG_SQL =
  'SELECT COUNT(*) AS total FROM market.stock_tags'

export const AUDIT_FINLAB_TAXONOMY_UNEXPECTED_PG_SQL =
  "SELECT COUNT(*) AS total " +
  "FROM market.finlab_taxonomy_tags " +
  "WHERE tag_type IN ('industry', 'industry_theme', 'subindustry') " +
  "AND NOT (" +
  "(tag_type = 'industry' AND source = $1) " +
  "OR (tag_type IN ('industry_theme', 'subindustry') AND source = $2)" +
  ")"

export const LOAD_PRIMARY_FINLAB_INDUSTRIES_PG_SQL =
  "SELECT symbol, tag " +
  "FROM (" +
  "SELECT symbol, tag, " +
  "ROW_NUMBER() OVER (" +
  "PARTITION BY symbol " +
  "ORDER BY sv_compat.sqlite_date(as_of_date) DESC NULLS LAST, tag ASC" +
  ") AS rn " +
  "FROM market.finlab_taxonomy_tags " +
  "WHERE tag_type = 'industry' AND source = $1" +
  ") AS ranked " +
  "WHERE rn = 1 " +
  "ORDER BY symbol ASC"

export const SYNC_CORE_STOCKS_SECTORS_PG_SQL =
  'SELECT symbol, sector, listing_market, delisted_date FROM core.stocks ORDER BY symbol ASC'

export const SYNC_CORE_STOCKS_UPDATE_SECTOR_PG_SQL =
  "UPDATE core.stocks SET sector = $1, updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') WHERE symbol = $2"
