/** Read-only D1 access for the monitoring Worker.
 * Every statement must be a single SELECT, WITH ... SELECT or EXPLAIN; anything else is refused before it
 * reaches D1. Results that report a write (rows_written, changes, changed_db) fail as a second guard.
 * Each binding is wrapped with one ReadLedger per request, so the response can carry D1's own rows_read. */

import { ReadOnlyViolation, assertReadOnlySql } from '../lib/readOnlySql'

export { ReadOnlyViolation, assertReadOnlySql }

export type ExecutedQuery = { db: string; sql: string; params: unknown[]; rowsRead: number }

export class ReadLedger {
  rowsRead = 0
  queries: ExecutedQuery[] = []
  constructor(readonly onQuery?: (query: ExecutedQuery) => void) {}
  record(query: ExecutedQuery): void {
    this.rowsRead += query.rowsRead
    this.queries.push(query)
    this.onQuery?.(query)
  }
}

function assertNoWrite(meta: D1Result['meta'] | undefined, db: string): void {
  if (Number(meta?.rows_written ?? 0) > 0 || Number(meta?.changes ?? 0) > 0 || meta?.changed_db === true) {
    throw new ReadOnlyViolation(`write reported by ${db}`)
  }
}

const INNER = Symbol('readOnlyInner')

type WrappedStatement = D1PreparedStatement & { [INNER]: { statement: D1PreparedStatement; sql: string; params: unknown[] } }

function wrapStatement(statement: D1PreparedStatement, sql: string, params: unknown[], dbName: string, ledger: ReadLedger): WrappedStatement {
  const all = async <T>(): Promise<D1Result<T>> => {
    const result = await statement.all<T>()
    assertNoWrite(result.meta, dbName)
    ledger.record({ db: dbName, sql, params, rowsRead: Number(result.meta?.rows_read ?? 0) })
    return result
  }
  const wrapped = {
    [INNER]: { statement, sql, params },
    bind: (...values: unknown[]) => wrapStatement(statement.bind(...values), sql, values, dbName, ledger),
    all,
    // first() and raw() return no meta; read through all() so rows_read is always accounted.
    first: async <T>(column?: string): Promise<T | null> => {
      const row = (await all<Record<string, unknown>>()).results?.[0]
      if (row == null) return null
      return (column ? row[column] ?? null : row) as T
    },
    run: async <T>() => all<T>(),
    raw: async () => { throw new ReadOnlyViolation('raw() is not supported') },
  }
  return wrapped as unknown as WrappedStatement
}

export function readOnlyD1(db: D1Database, dbName: string, ledger: ReadLedger): D1Database {
  const wrapped = {
    prepare(sql: string) {
      assertReadOnlySql(sql)
      return wrapStatement(db.prepare(sql), sql, [], dbName, ledger)
    },
    async batch<T>(statements: D1PreparedStatement[]): Promise<D1Result<T>[]> {
      const inner = statements.map((statement) => {
        const unwrapped = (statement as WrappedStatement)[INNER]
        if (!unwrapped) throw new ReadOnlyViolation('batch accepts only statements prepared by this wrapper')
        return unwrapped
      })
      const results = await db.batch<T>(inner.map((item) => item.statement))
      results.forEach((result, index) => {
        assertNoWrite(result.meta, dbName)
        ledger.record({ db: dbName, sql: inner[index].sql, params: inner[index].params, rowsRead: Number(result.meta?.rows_read ?? 0) })
      })
      return results
    },
    exec: async () => { throw new ReadOnlyViolation('exec() is not allowed') },
    dump: async () => { throw new ReadOnlyViolation('dump() is not allowed') },
    withSession: () => { throw new ReadOnlyViolation('withSession() is not allowed') },
  }
  return wrapped as unknown as D1Database
}
