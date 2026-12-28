/**
 * Card #1028: Opt-in Test-Only Worker PG16 Runtime Lock-Evidence Recorder.
 *
 * `.testSupport.ts` is excluded from production `tsconfig.json`, `inventory_all_sql.py`,
 * and `release.py` — ZERO production behavior change and ZERO prod bundle impact.
 *
 * Activated ONLY when `process.env.SV_RECORD_PG_LOCK_EVIDENCE` is set (or an explicit
 * `recordPath` is passed). Appends non-sensitive JSONL evidence records matching the
 * exact schema consumed by `scripts/cloudsql/audit_per_statement_write_locks.py`.
 */
import { appendFileSync, mkdirSync } from 'node:fs'
import { dirname } from 'node:path'
import type { DataDomain } from './dataDomainRegistry'
import {
  getCurrentActivePgTransaction,
  isRequiredLockHeld,
  normalizeDynamicSqlPattern,
  sqlSha8,
  type PgResolvedSql,
  type PgSqlRegistryLookup,
} from './pgD1Adapter'

export const PG_LOCK_EVIDENCE_ENV_VAR = 'SV_RECORD_PG_LOCK_EVIDENCE'

export interface PgLockEvidenceRecord {
  readonly runtime: 'worker'
  readonly test_file: string
  readonly domain: DataDomain
  readonly direction: 'read' | 'write'
  readonly sql_sha8: string
  readonly normalized_sql_sha8: string
  readonly dynamic_pattern: string
  readonly d1_sql_preview: string
  readonly in_tx: boolean
  readonly held_locks: readonly {
    readonly kind: string
    readonly domain: string
    readonly key: string
    readonly hash_fn: string
    readonly sql: string
    readonly lock_tag: string
  }[]
  readonly required_locks: readonly string[]
  readonly lock_satisfied: boolean
  readonly pg16_verified: boolean
}

function normalizeSqlWhitespace(sql: string): string {
  return String(sql ?? '').trim().replace(/\s+/g, ' ')
}

/**
 * Wrap any `PgSqlRegistryLookup` in a live PG16 test so every resolved SQL statement
 * records its actual active PG transaction and held locks to JSONL.
 */
export function wrapRegistryWithPgLockEvidenceRecorder(
  inner: PgSqlRegistryLookup,
  testFile: string,
  options?: { readonly recordPath?: string; readonly pg16Verified?: boolean },
): PgSqlRegistryLookup {
  const targetPath = (options?.recordPath ?? process.env[PG_LOCK_EVIDENCE_ENV_VAR] ?? '').trim()
  if (!targetPath) {
    return inner
  }
  const pg16Verified = options?.pg16Verified !== false

  return {
    resolve(domain: DataDomain, d1Sql: string, params: readonly unknown[]): PgResolvedSql | null {
      const resolved = inner.resolve(domain, d1Sql, params)
      if (!resolved) return null

      const activeTx = getCurrentActivePgTransaction()
      const requiredLocks = (resolved.locks ?? [])
        .map((l) => String(l ?? '').trim())
        .filter((l) => l.length > 0 && l.toLowerCase() !== 'single_row')

      const lockSatisfied =
        requiredLocks.length === 0 ||
        (activeTx !== null && requiredLocks.every((req) => isRequiredLockHeld(activeTx, req)))

      const normSql = normalizeSqlWhitespace(d1Sql)
      const record: PgLockEvidenceRecord = {
        runtime: 'worker',
        test_file: testFile,
        domain,
        direction: resolved.direction,
        sql_sha8: sqlSha8(d1Sql),
        normalized_sql_sha8: sqlSha8(normSql),
        dynamic_pattern: normalizeDynamicSqlPattern(normSql),
        d1_sql_preview: normSql.slice(0, 160),
        in_tx: activeTx !== null,
        held_locks: (activeTx?.heldLocks ?? []).map((h) => ({
          kind: h.kind,
          domain: h.domain,
          key: h.key,
          hash_fn: h.hashFn ?? 'hashtextextended',
          sql: h.sql ?? '',
          lock_tag: h.lockTag ?? '',
        })),
        required_locks: requiredLocks,
        lock_satisfied: lockSatisfied,
        pg16_verified: pg16Verified,
      }

      mkdirSync(dirname(targetPath), { recursive: true })
      appendFileSync(targetPath, `${JSON.stringify(record)}\n`, 'utf8')
      return resolved
    },
  }
}
