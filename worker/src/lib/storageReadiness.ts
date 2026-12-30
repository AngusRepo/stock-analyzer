import type { Bindings } from '../types'
import { shadowDatabaseForDataDomain, tablesForDataDomainRouteReady, type DataDomain } from './dataDomainRegistry'

const DOMAIN_BASELINES: Partial<Record<DataDomain, string>> = {
  execution: '0001_execution_baseline.sql',
  paper: '0001_paper_baseline.sql',
}

export interface DomainSchemaReadiness {
  domain: 'execution' | 'paper'
  migration_catalog: 'domain_baseline'
  expected_migration: string
  applied_migrations: string[]
  pending_migrations: number
  expected_tables: number
  present_tables: number
  missing_tables: string[]
  ready: boolean
  error: string | null
}

async function inspectDomain(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  domain: 'execution' | 'paper',
): Promise<DomainSchemaReadiness> {
  const expectedMigration = DOMAIN_BASELINES[domain]!
  const expectedTables = tablesForDataDomainRouteReady(domain)
  const db = shadowDatabaseForDataDomain(env, domain)
  if (!db) {
    return {
      domain, migration_catalog: 'domain_baseline', expected_migration: expectedMigration,
      applied_migrations: [], pending_migrations: 1, expected_tables: expectedTables.length,
      present_tables: 0, missing_tables: expectedTables, ready: false,
      error: `data_domain_shadow_binding_missing:${domain}`,
    }
  }
  try {
    const [migrationResult, schemaResult] = await Promise.all([
      db.prepare('SELECT name FROM d1_migrations ORDER BY id').all<{ name: string }>(),
      db.prepare("SELECT name FROM sqlite_schema WHERE type='table'").all<{ name: string }>(),
    ])
    const appliedMigrations = (migrationResult.results ?? []).map((row) => String(row.name))
    const presentSet = new Set((schemaResult.results ?? []).map((row) => String(row.name)))
    const missingTables = expectedTables.filter((table) => !presentSet.has(table))
    const pendingMigrations = appliedMigrations.includes(expectedMigration) ? 0 : 1
    return {
      domain, migration_catalog: 'domain_baseline', expected_migration: expectedMigration,
      applied_migrations: appliedMigrations, pending_migrations: pendingMigrations,
      expected_tables: expectedTables.length, present_tables: expectedTables.length - missingTables.length,
      missing_tables: missingTables,
      ready: pendingMigrations === 0 && missingTables.length === 0,
      error: null,
    }
  } catch (error) {
    return {
      domain, migration_catalog: 'domain_baseline', expected_migration: expectedMigration,
      applied_migrations: [], pending_migrations: 1, expected_tables: expectedTables.length,
      present_tables: 0, missing_tables: expectedTables, ready: false,
      error: error instanceof Error ? error.message : String(error),
    }
  }
}

export async function inspectSplitDomainSchemaReadiness(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
): Promise<DomainSchemaReadiness[]> {
  return Promise.all([inspectDomain(env, 'execution'), inspectDomain(env, 'paper')])
}

// Card #956 (P3 ops 956-ng): Additive PG-native catalog SQL & verifier companion (D1 runtime untouched).
// Read-only `pg_catalog.pg_class` / `pg_catalog.pg_namespace` table-presence check for `execution` / `paper`.
// Note: In D1 each domain is a separate SQLite DB (`sqlite_schema` has no schema filter); in PG all domains
// live as schemas in one database so `$1` binds the validated domain schema name (`'execution'` | `'paper'`).
export type SplitDomainPgReadinessTarget = 'execution' | 'paper'

export const STORAGE_READINESS_PG_SQL = {
  listDomainTables: {
    statementKey: 'system_meta:read:414ca9f0db21e58d',
    pgSql: `SELECT c.relname::text AS name
  FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = $1
   AND c.relkind IN ('r', 'p')
 ORDER BY c.relname ASC`,
  },
} as const

export function verifySplitDomainTablesPg(
  domain: SplitDomainPgReadinessTarget,
  tableRows: readonly { name: string }[],
): {
  domain: SplitDomainPgReadinessTarget
  expected_tables: number
  present_tables: number
  missing_tables: string[]
  ready: boolean
} {
  if (domain !== 'execution' && domain !== 'paper') {
    throw new Error(`storage_readiness_pg_invalid_domain:${String(domain)}`)
  }
  const expectedTables = tablesForDataDomainRouteReady(domain)
  const presentSet = new Set(tableRows.map((row) => String(row.name)))
  const missingTables = expectedTables.filter((table) => !presentSet.has(table))
  return {
    domain,
    expected_tables: expectedTables.length,
    present_tables: expectedTables.length - missingTables.length,
    missing_tables: missingTables,
    ready: missingTables.length === 0,
  }
}
