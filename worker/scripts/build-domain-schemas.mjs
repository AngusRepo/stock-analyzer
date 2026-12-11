import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { isDeepStrictEqual } from 'node:util'
import { pathToFileURL } from 'node:url'

export const DOMAINS = ['core', 'market', 'learning', 'ops', 'execution', 'paper', 'research']

// core/0001_core_baseline.sql was retroactively edited in commit 97ad1a08 (2026-08-20)
// to include columns originally added by 0004-0006. Replaying from a blank DB therefore
// hits "duplicate column name" on these three immutable migrations. Tolerated here only;
// migration files are left untouched (see Card #510 / #581 guardrail A1).
export const REPLAY_TOLERATED = {
  core: new Set([
    '0004_market_risk_extended_columns.sql',
    '0005_stocks_lifecycle_columns.sql',
    '0006_daily_recommendations_industry.sql',
  ]),
}

const FIX_HINT =
  '新增 migration 後執行 `node scripts/build-domain-schemas.mjs`；不要手改 domain-schemas'

export function sqlStatements(input) {
  const output = []
  let current = ''
  let quote = null
  let word = ''
  let triggerDepth = 0
  let inLineComment = false
  let inBlockComment = false

  const finishWord = () => {
    if (word && /^\s*CREATE\s+(?:TEMP(?:ORARY)?\s+)?TRIGGER\b/i.test(current)) {
      if (/^(BEGIN|CASE)$/i.test(word)) triggerDepth++
      if (/^END$/i.test(word)) triggerDepth = Math.max(0, triggerDepth - 1)
    }
    word = ''
  }

  for (let i = 0; i < input.length; i++) {
    const ch = input[i]
    const next = input[i + 1]

    if (inLineComment) {
      if (ch === '\n') {
        inLineComment = false
        current += ch
      }
      continue
    }
    if (inBlockComment) {
      if (ch === '*' && next === '/') {
        inBlockComment = false
        i++
        current += ' '
      }
      continue
    }
    if (quote) {
      current += ch
      if (ch === quote) {
        if (next === quote) {
          current += input[++i]
          continue
        }
        quote = null
      }
      continue
    }
    if (ch === '-' && next === '-') {
      finishWord()
      inLineComment = true
      i++
      continue
    }
    if (ch === '/' && next === '*') {
      finishWord()
      inBlockComment = true
      i++
      continue
    }
    if (ch === "'" || ch === '"' || ch === '`' || ch === '[') {
      finishWord()
      quote = ch === '[' ? ']' : ch
      current += ch
      continue
    }
    if (/[A-Za-z_]/.test(ch)) {
      word += ch
    } else {
      finishWord()
    }
    if (ch === ';' && triggerDepth === 0) {
      if (current.trim()) output.push(current.trim())
      current = ''
      continue
    }
    current += ch
  }
  finishWord()
  if (current.trim()) output.push(current.trim())
  return output
}

export function normalizeSql(sql) {
  return String(sql)
    .replace(/\s+\)/g, ')')
    .replace(/\(\s+/g, '(')
    .replace(/\s+/g, ' ')
    .replace(/\s+IF\s+NOT\s+EXISTS\b/gi, '')
    .trim()
}

export function isExcludedObject(obj) {
  return (
    obj.name.startsWith('sqlite_') ||
    obj.tbl_name.startsWith('data_domain_') ||
    obj.tbl_name.startsWith('domain_projection_')
  )
}

export function replayDomainMigrations(root, domain) {
  const dir = path.join(root, 'domain-migrations', domain)
  if (!fs.existsSync(dir)) {
    throw new Error(`domain migrations directory missing: ${dir}`)
  }
  const files = fs.readdirSync(dir).filter((name) => name.endsWith('.sql')).sort()
  const db = new DatabaseSync(':memory:')
  try {
    for (const file of files) {
      const sql = fs.readFileSync(path.join(dir, file), 'utf8')
      for (const stmt of sqlStatements(sql)) {
        try {
          db.exec(stmt)
        } catch (err) {
          const msg = String(err?.message ?? err)
          if (REPLAY_TOLERATED[domain]?.has(file) && /duplicate column name/i.test(msg)) {
            continue
          }
          throw new Error(
            `migration replay failed (${domain}/${file}): ${msg}\n  statement: ${stmt.slice(0, 160)}`,
          )
        }
      }
    }
    return db
  } catch (err) {
    db.close()
    throw err
  }
}

function readSchemaObjects(db) {
  return db
    .prepare(
      `SELECT type, name, tbl_name, sql, rowid
       FROM sqlite_master
       WHERE type IN ('table', 'index', 'trigger', 'view')
         AND sql IS NOT NULL
       ORDER BY rowid`,
    )
    .all()
    .map((row) => ({
      type: String(row.type),
      name: String(row.name),
      tbl_name: String(row.tbl_name),
      sql: String(row.sql),
    }))
    .filter((obj) => !isExcludedObject(obj))
}

function readTableColumns(db, tableName) {
  const escaped = tableName.replace(/"/g, '""')
  return db
    .prepare(`PRAGMA table_xinfo("${escaped}")`)
    .all()
    .map((row) => ({
      name: String(row.name),
      type: String(row.type ?? ''),
      notnull: Number(row.notnull),
      dflt_value: row.dflt_value === null ? null : String(row.dflt_value),
      pk: Number(row.pk),
      hidden: Number(row.hidden),
    }))
}

export function computeTableDriftFingerprint(replayCols, schemaCols) {
  const replayByName = new Map(replayCols.map((c) => [c.name, c]))
  const schemaByName = new Map(schemaCols.map((c) => [c.name, c]))
  const columnsMissingInSchema = replayCols.filter((c) => !schemaByName.has(c.name))
  const columnsExtraInSchema = schemaCols.filter((c) => !replayByName.has(c.name))
  const columnAttrDiffs = []
  for (const col of replayCols) {
    const schemaCol = schemaByName.get(col.name)
    if (!schemaCol) continue
    if (!isDeepStrictEqual(col, schemaCol)) {
      columnAttrDiffs.push({ name: col.name, replay: col, schema: schemaCol })
    }
  }
  const replayOrder = replayCols.map((c) => c.name)
  const schemaOrder = schemaCols.map((c) => c.name)
  const orderChanged = !isDeepStrictEqual(replayOrder, schemaOrder)
  return {
    kind: 'table',
    columns_missing_in_schema: columnsMissingInSchema,
    columns_extra_in_schema: columnsExtraInSchema,
    column_attr_diffs: columnAttrDiffs,
    column_order_diff: orderChanged ? { replay: replayOrder, schema: schemaOrder } : null,
  }
}

export function diffDomain(root, domain) {
  const schemaPath = path.join(root, 'domain-schemas', `${domain}.sql`)
  if (!fs.existsSync(schemaPath)) {
    throw new Error(`domain schema file missing: ${schemaPath}`)
  }
  const replayDb = replayDomainMigrations(root, domain)
  const schemaDb = new DatabaseSync(':memory:')
  try {
    const schemaSql = fs.readFileSync(schemaPath, 'utf8')
    try {
      schemaDb.exec(schemaSql)
    } catch (err) {
      throw new Error(`schema load failed (domain-schemas/${domain}.sql): ${err?.message ?? err}`)
    }

    const replayObjects = readSchemaObjects(replayDb)
    const schemaObjects = readSchemaObjects(schemaDb)
    const replayMap = new Map(replayObjects.map((o) => [`${o.type}:${o.name}`, o]))
    const schemaMap = new Map(schemaObjects.map((o) => [`${o.type}:${o.name}`, o]))

    const missing = []
    const extra = []
    const drift = []

    for (const obj of replayObjects) {
      const key = `${obj.type}:${obj.name}`
      if (!schemaMap.has(key)) {
        missing.push({ domain, key, ...obj })
      }
    }

    for (const obj of schemaObjects) {
      const key = `${obj.type}:${obj.name}`
      if (!replayMap.has(key)) {
        extra.push({ domain, key, ...obj })
      }
    }

    for (const obj of replayObjects) {
      const key = `${obj.type}:${obj.name}`
      const schemaObj = schemaMap.get(key)
      if (!schemaObj) continue
      const driftId = `${domain}:${obj.type}:${obj.name}`
      if (obj.type === 'table') {
        const replayCols = readTableColumns(replayDb, obj.name)
        const schemaCols = readTableColumns(schemaDb, schemaObj.name)
        if (!isDeepStrictEqual(replayCols, schemaCols)) {
          drift.push({
            domain,
            key,
            driftId,
            type: obj.type,
            name: obj.name,
            fingerprint: computeTableDriftFingerprint(replayCols, schemaCols),
          })
        }
      } else {
        const replayNorm = normalizeSql(obj.sql)
        const schemaNorm = normalizeSql(schemaObj.sql)
        if (replayNorm !== schemaNorm) {
          drift.push({
            domain,
            key,
            driftId,
            type: obj.type,
            name: obj.name,
            fingerprint: {
              kind: obj.type,
              replay_sql: replayNorm,
              schema_sql: schemaNorm,
            },
          })
        }
      }
    }

    return { domain, missing, extra, drift }
  } finally {
    replayDb.close()
    schemaDb.close()
  }
}

export function loadKnownDrift(root) {
  const filePath = path.join(root, 'scripts/domain-schema-known-drift.json')
  if (!fs.existsSync(filePath)) {
    throw new Error(`known drift manifest missing: ${filePath}`)
  }
  const parsed = JSON.parse(fs.readFileSync(filePath, 'utf8'))
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(`known drift manifest must be a JSON object: ${filePath}`)
  }
  return parsed
}

export function evaluateDomainParity(diff, knownDrift) {
  const unregisteredDrift = []
  const fingerprintMismatch = []
  const matchedKnownIds = new Set()

  for (const item of diff.drift) {
    const entry = knownDrift[item.driftId]
    if (!entry) {
      unregisteredDrift.push(item)
      continue
    }
    matchedKnownIds.add(item.driftId)
    if (!isDeepStrictEqual(entry.fingerprint, item.fingerprint)) {
      fingerprintMismatch.push({
        ...item,
        expectedFingerprint: entry.fingerprint,
      })
    }
  }

  const staleKnownDrift = []
  const prefix = `${diff.domain}:`
  for (const driftId of Object.keys(knownDrift)) {
    if (driftId.startsWith(prefix) && !matchedKnownIds.has(driftId)) {
      staleKnownDrift.push({ domain: diff.domain, driftId })
    }
  }

  return {
    domain: diff.domain,
    missing: diff.missing,
    extra: diff.extra,
    unregisteredDrift,
    fingerprintMismatch,
    staleKnownDrift,
  }
}

export function formatAppendedDdl(sql) {
  const lf = String(sql).replace(/\r\n/g, '\n').trim()
  const withIfNotExists = lf.replace(
    /^CREATE\s+(TABLE|UNIQUE\s+INDEX|INDEX|TRIGGER|VIEW)\s+(?!IF\s+NOT\s+EXISTS\b)/i,
    (_, kind) => `CREATE ${kind.replace(/\s+/g, ' ').toUpperCase()} IF NOT EXISTS `,
  )
  return withIfNotExists.endsWith(';') ? withIfNotExists : `${withIfNotExists};`
}

export function buildUpdatedSchemaContent(existingText, domain, missingObjects) {
  if (missingObjects.length === 0) return existingText

  const newHeader = `-- Legacy snapshot plus objects synced from domain-migrations/${domain}. Change schema only through a migration, then run: node scripts/build-domain-schemas.mjs`
  const syncMarker = `-- Synced from domain-migrations/${domain}; do not edit by hand.`

  const normalized = existingText.replace(/\r\n/g, '\n')
  const firstNewline = normalized.indexOf('\n')
  let body = normalized
  if (firstNewline >= 0) {
    const firstLine = normalized.slice(0, firstNewline)
    if (
      firstLine.startsWith('-- Generated from schema.sql plus production snapshot fallback') ||
      firstLine.startsWith('-- Legacy snapshot plus objects synced from domain-migrations/')
    ) {
      body = newHeader + normalized.slice(firstNewline)
    }
  } else if (
    normalized.startsWith('-- Generated from schema.sql plus production snapshot fallback') ||
    normalized.startsWith('-- Legacy snapshot plus objects synced from domain-migrations/')
  ) {
    body = newHeader
  }

  const ddlBlock = missingObjects.map((obj) => formatAppendedDdl(obj.sql)).join('\n\n')
  const trimmedBody = body.replace(/\n+$/, '')
  if (trimmedBody.includes(syncMarker)) {
    return `${trimmedBody}\n\n${ddlBlock}\n`
  }
  return `${trimmedBody}\n\n${syncMarker}\n\n${ddlBlock}\n`
}

function formatParityFailures(evaluations, includeMissing) {
  const lines = []
  for (const ev of evaluations) {
    if (includeMissing) {
      for (const obj of ev.missing) {
        lines.push(
          `[missing] domain=${ev.domain} type=${obj.type} name=${obj.name} (in migrations replay, missing in domain-schemas/${ev.domain}.sql)`,
        )
      }
    }
    for (const obj of ev.extra) {
      lines.push(
        `[extra] domain=${ev.domain} type=${obj.type} name=${obj.name} (in domain-schemas/${ev.domain}.sql, not in migrations replay)`,
      )
    }
    for (const item of ev.unregisteredDrift) {
      lines.push(
        `[drift] domain=${ev.domain} type=${item.type} name=${item.name} id=${item.driftId} (unregistered drift not in domain-schema-known-drift.json)`,
      )
    }
    for (const item of ev.fingerprintMismatch) {
      lines.push(
        `[drift-fingerprint-mismatch] domain=${ev.domain} type=${item.type} name=${item.name} id=${item.driftId} (actual drift differs from domain-schema-known-drift.json fingerprint)`,
      )
    }
    for (const item of ev.staleKnownDrift) {
      lines.push(
        `[stale-known-drift] domain=${ev.domain} id=${item.driftId} (drift no longer exists; remove this entry from worker/scripts/domain-schema-known-drift.json)`,
      )
    }
  }
  if (lines.length > 0) {
    lines.push(`Hint: ${FIX_HINT}`)
  }
  return lines
}

function parseArgs(argv) {
  const opts = {
    check: false,
    domain: null,
    root: path.resolve(import.meta.dirname, '..'),
  }
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === '--check') {
      opts.check = true
    } else if (arg === '--domain') {
      const value = argv[++i]
      if (!value) throw new Error('--domain requires a value')
      opts.domain = value
    } else if (arg === '--root') {
      const value = argv[++i]
      if (!value) throw new Error('--root requires a value')
      opts.root = path.resolve(value)
    } else {
      throw new Error(`unknown argument: ${arg}`)
    }
  }
  if (opts.domain && !DOMAINS.includes(opts.domain)) {
    throw new Error(`invalid domain "${opts.domain}"; expected one of: ${DOMAINS.join(', ')}`)
  }
  return opts
}

function main(argv) {
  const opts = parseArgs(argv)
  const targetDomains = opts.domain ? [opts.domain] : DOMAINS
  const knownDrift = loadKnownDrift(opts.root)

  if (!opts.domain) {
    for (const driftId of Object.keys(knownDrift)) {
      const domain = driftId.split(':')[0]
      if (!DOMAINS.includes(domain)) {
        console.error(`[invalid-known-drift] unknown domain in entry: ${driftId}`)
        process.exit(1)
      }
    }
  }

  const evaluations = targetDomains.map((domain) => {
    const diff = diffDomain(opts.root, domain)
    return evaluateDomainParity(diff, knownDrift)
  })

  if (opts.check) {
    const failures = formatParityFailures(evaluations, true)
    if (failures.length > 0) {
      for (const line of failures) console.error(line)
      process.exit(1)
    }
    for (const ev of evaluations) {
      console.log(`${ev.domain}: ok (missing=0 extra=0 drift=0)`)
    }
    return
  }

  const blocking = formatParityFailures(evaluations, false)
  if (blocking.length > 0) {
    for (const line of blocking) console.error(line)
    process.exit(1)
  }

  for (const ev of evaluations) {
    if (ev.missing.length === 0) {
      console.log(`${ev.domain}: up-to-date (added=0)`)
      continue
    }
    const schemaPath = path.join(opts.root, 'domain-schemas', `${ev.domain}.sql`)
    const existing = fs.readFileSync(schemaPath, 'utf8')
    const updated = buildUpdatedSchemaContent(existing, ev.domain, ev.missing)
    fs.writeFileSync(schemaPath, updated, 'utf8')
    const counts = { table: 0, index: 0, trigger: 0, view: 0 }
    for (const obj of ev.missing) {
      counts[obj.type] = (counts[obj.type] ?? 0) + 1
    }
    console.log(
      `${ev.domain}: synced added=${ev.missing.length} (table=${counts.table} index=${counts.index} trigger=${counts.trigger} view=${counts.view})`,
    )
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  try {
    main(process.argv.slice(2))
  } catch (err) {
    console.error(err instanceof Error ? err.message : String(err))
    console.error(`Hint: ${FIX_HINT}`)
    process.exit(1)
  }
}
