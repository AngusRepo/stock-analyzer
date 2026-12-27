/**
 * Unified SQLite/D1 + PostgreSQL schema error classification (Card #988 W1 / PR #955 CR).
 *
 * Matches both:
 *   - D1 / SQLite text messages (`no such table`, `no such column`)
 *   - PostgreSQL SQLSTATE codes (`42P01` undefined_table, `42703` undefined_column),
 *     whether exposed on `.sqlstate`, `.code` (`42P01` / `pg_42P01`), or inside
 *     redacted adapter messages (`pg_adapter_error:pg_42P01:...` / `pg_execution_error:pg_42P01:...`).
 */

function extractErrorCodes(error: unknown): { code: string; sqlstate: string; text: string } {
  if (error && typeof error === 'object') {
    const rec = error as Record<string, unknown>
    const code = typeof rec.code === 'string' ? rec.code.trim() : ''
    const sqlstate = typeof rec.sqlstate === 'string' ? rec.sqlstate.trim() : ''
    const msg = typeof rec.message === 'string' ? rec.message : String(error)
    return { code, sqlstate, text: msg }
  }
  return { code: '', sqlstate: '', text: String(error ?? '') }
}

export function isMissingTableError(error: unknown): boolean {
  const { code, sqlstate, text } = extractErrorCodes(error)
  if (sqlstate === '42P01' || code === '42P01' || code === 'pg_42P01') return true
  return /no such table|\bpg_42P01\b|\bundefined_table\b/i.test(text)
}

export function isMissingColumnError(error: unknown): boolean {
  const { code, sqlstate, text } = extractErrorCodes(error)
  if (sqlstate === '42703' || code === '42703' || code === 'pg_42703') return true
  return /no such column|\bpg_42703\b|\bundefined_column\b/i.test(text)
}
