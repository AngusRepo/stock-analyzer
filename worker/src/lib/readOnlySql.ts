/** Read-only SQL guard shared by the monitoring Worker (`readOnlyD1`) and the main Worker (`writeFreeze`).
 * Kept under `worker/src/lib/` so `worker/src/monitoring/` stays isolated (`monitoring_isolated === true`).
 * Every statement must be a single SELECT, WITH ... SELECT or EXPLAIN; anything else is refused before it
 * reaches D1 or PostgreSQL. */

export class ReadOnlyViolation extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'ReadOnlyViolation'
  }
}

// Statement keywords that change data, schema or connection state. REPLACE alone is the replace()
// function, so only REPLACE INTO counts; INSERT OR REPLACE is caught by INSERT.
const FORBIDDEN = /\b(INSERT|UPDATE|DELETE|UPSERT|REPLACE\s+INTO|CREATE|DROP|ALTER|ATTACH|DETACH|PRAGMA|VACUUM|REINDEX|ANALYZE|BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE|RETURNING|TRIGGER)\b/i

/** SQL with comments, string literals and quoted identifiers blanked out, so keywords inside them do not count. */
function codeOnly(sql: string): string {
  let out = ''
  for (let i = 0; i < sql.length;) {
    const c = sql[i]
    const next = sql[i + 1]
    if (c === '-' && next === '-') {
      const end = sql.indexOf('\n', i)
      i = end < 0 ? sql.length : end
      out += ' '
    } else if (c === '/' && next === '*') {
      const end = sql.indexOf('*/', i + 2)
      if (end < 0) throw new ReadOnlyViolation('unterminated comment')
      i = end + 2
      out += ' '
    } else if (c === "'" || c === '"' || c === '`' || c === '[') {
      const close = c === '[' ? ']' : c
      let j = i + 1
      for (;;) {
        const k = sql.indexOf(close, j)
        if (k < 0) throw new ReadOnlyViolation('unterminated quote')
        // A doubled quote is an escaped quote inside the literal.
        if (close !== ']' && sql[k + 1] === close) { j = k + 2; continue }
        i = k + 1
        break
      }
      out += c === "'" ? "''" : ' x '
    } else {
      out += c
      i += 1
    }
  }
  return out
}

/** Throws unless sql is one read-only statement (SELECT, WITH ... SELECT or EXPLAIN [QUERY PLAN] SELECT). */
export function assertReadOnlySql(sql: string): void {
  const code = codeOnly(String(sql ?? '')).trim().replace(/;\s*$/, '')
  if (!code) throw new ReadOnlyViolation('empty statement')
  if (code.includes(';')) throw new ReadOnlyViolation('multiple statements')
  if (!/^(SELECT|WITH|EXPLAIN)\b/i.test(code)) throw new ReadOnlyViolation(`not a read: ${code.slice(0, 40)}`)
  const forbidden = FORBIDDEN.exec(code)
  if (forbidden) throw new ReadOnlyViolation(`forbidden keyword ${forbidden[1].toUpperCase()}`)
  if (!/\bSELECT\b/i.test(code)) throw new ReadOnlyViolation('no SELECT')
}
