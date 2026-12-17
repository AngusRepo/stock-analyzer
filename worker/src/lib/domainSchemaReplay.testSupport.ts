import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { fileURLToPath } from 'node:url'
import {
  replayDomainMigrations,
  sqlStatements,
} from '../../scripts/build-domain-schemas.mjs'

export type DomainName =
  | 'core'
  | 'market'
  | 'learning'
  | 'ops'
  | 'execution'
  | 'paper'
  | 'research'

const WORKER_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..')

export function domainSchemaPath(domain: DomainName): string {
  return path.join(WORKER_ROOT, 'domain-schemas', `${domain}.sql`)
}

export function readDomainSchema(domain: DomainName): string {
  return fs.readFileSync(domainSchemaPath(domain), 'utf8')
}

export function domainSchemaStatements(domain: DomainName): string[] {
  return sqlStatements(readDomainSchema(domain))
}

/**
 * Replays domain-migrations/<domain> into an in-memory SQLite DB up to `untilFile`.
 * Set `inclusive: false` to obtain the exact pre-migration state before `untilFile`.
 */
export function replayDomainUntil(
  domain: DomainName,
  untilFile: string,
  options: { inclusive?: boolean } = {},
): DatabaseSync {
  return replayDomainMigrations(WORKER_ROOT, domain, {
    untilFile,
    inclusive: options.inclusive ?? true,
    includeRuntimeControlTriggers: false,
  })
}

/**
 * Extracts idempotent seed INSERT statements (`INSERT OR IGNORE INTO ...` /
 * `INSERT INTO ... ON CONFLICT ... DO NOTHING`) from a specific domain migration
 * so pure-DDL domain-schemas fixtures can load migration-seeded config rows without
 * duplicating seed SQL or re-executing ALTER TABLE statements.
 */
export function applyMigrationSeedInserts(
  db: DatabaseSync,
  domain: DomainName,
  migrationFiles: readonly string[],
  tableAllowlist?: ReadonlySet<string>,
): void {
  const dir = path.join(WORKER_ROOT, 'domain-migrations', domain)
  for (const file of migrationFiles) {
    const raw = fs.readFileSync(path.join(dir, file), 'utf8')
    for (const stmt of sqlStatements(raw)) {
      const m = stmt.match(/^\s*INSERT\s+(?:OR\s+IGNORE\s+)?INTO\s+["`[]?([A-Za-z0-9_]+)["`\]]?/i)
      if (!m) continue
      const table = m[1]
      if (tableAllowlist && !tableAllowlist.has(table)) continue
      const idempotentStmt = /^\s*INSERT\s+OR\s+IGNORE\b/i.test(stmt)
        ? stmt
        : stmt.replace(/^\s*INSERT\s+INTO\b/i, 'INSERT OR IGNORE INTO')
      db.exec(idempotentStmt)
    }
  }
}

export function seedOpsRetentionDefaults(db: DatabaseSync): void {
  applyMigrationSeedInserts(
    db,
    'ops',
    ['0001_ops_baseline.sql', '0007_strategy_multi_horizon_projection_status.sql'],
    new Set(['data_retention_policies']),
  )
}

export function seedLearningNavAuthority(db: DatabaseSync): void {
  applyMigrationSeedInserts(
    db,
    'learning',
    ['0052_strategy_paper_nav_authority.sql'],
    new Set(['strategy_replacement_authority_v1']),
  )
}

export function seedPaperL4PortfolioHead(db: DatabaseSync): void {
  applyMigrationSeedInserts(
    db,
    'paper',
    ['0005_l4_distribution.sql'],
    new Set(['l4_portfolio_head_v1']),
  )
}
