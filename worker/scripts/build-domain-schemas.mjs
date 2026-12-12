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

const KNOWN_DRIFT_KEY_RE =
  /^(core|market|learning|ops|execution|paper|research):(table|index|trigger|view):[A-Za-z0-9_]+$/

export const SYNC_BLOCK_FIX_HINT =
  '同步區塊差異（新增／ALTER／DROP）：新增或更新 migration 後執行 `node scripts/build-domain-schemas.mjs` 重寫同步區塊；不要手改同步區塊'

export const LEGACY_SECTION_FIX_HINT =
  'legacy 區差異（無法由產生器自動修補）：請二擇一：(1) 把這個物件搬進同步區塊，或 (2) 加進 worker/scripts/domain-schema-known-drift.json，並寫明 reason 和 followup'

export const STALE_KNOWN_DRIFT_HINT =
  '過期的 known-drift 條目：請從 worker/scripts/domain-schema-known-drift.json 移除不再有差異的項目'

export function headerLineForDomain(domain) {
  return `-- Legacy snapshot (above sync marker) plus objects synced from domain-migrations/${domain}. Sync-block objects: run \`node scripts/build-domain-schemas.mjs\` after migrations; legacy-section drift: move object into sync block or add to domain-schema-known-drift.json with reason and followup.`
}

export function syncMarkerPrefixForDomain(domain) {
  return `-- Synced from domain-migrations/${domain}`
}

export function syncMarkerLineForDomain(domain) {
  return `-- Synced from domain-migrations/${domain}; rewritten by scripts/build-domain-schemas.mjs (do not edit by hand).`
}

export function splitSchemaSections(text, domain) {
  const normalized = String(text).replace(/\r\n/g, '\n')
  const prefix = syncMarkerPrefixForDomain(domain)
  const lines = normalized.split('\n')
  const markerIdx = lines.findIndex((line) => line.startsWith(prefix))
  if (markerIdx === -1) {
    return {
      hasSyncMarker: false,
      legacyText: normalized,
      syncText: '',
    }
  }
  return {
    hasSyncMarker: true,
    legacyText: lines.slice(0, markerIdx).join('\n').replace(/\n+$/, '') + '\n',
    syncText: lines.slice(markerIdx + 1).join('\n'),
  }
}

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
  const legacyDb = new DatabaseSync(':memory:')
  try {
    const schemaSql = fs.readFileSync(schemaPath, 'utf8')
    const { legacyText } = splitSchemaSections(schemaSql, domain)
    try {
      schemaDb.exec(schemaSql)
    } catch (err) {
      throw new Error(`schema load failed (domain-schemas/${domain}.sql): ${err?.message ?? err}`)
    }
    try {
      legacyDb.exec(legacyText)
    } catch (err) {
      throw new Error(`legacy schema load failed (domain-schemas/${domain}.sql): ${err?.message ?? err}`)
    }

    const replayObjects = readSchemaObjects(replayDb)
    const schemaObjects = readSchemaObjects(schemaDb)
    const legacyObjects = readSchemaObjects(legacyDb)
    const replayMap = new Map(replayObjects.map((o) => [`${o.type}:${o.name}`, o]))
    const schemaMap = new Map(schemaObjects.map((o) => [`${o.type}:${o.name}`, o]))
    const legacyKeys = new Set(legacyObjects.map((o) => `${o.type}:${o.name}`))

    const missing = []
    const extra = []
    const drift = []

    for (const obj of replayObjects) {
      const key = `${obj.type}:${obj.name}`
      if (!schemaMap.has(key)) {
        missing.push({ domain, key, section: 'sync', ...obj })
      }
    }

    for (const obj of schemaObjects) {
      const key = `${obj.type}:${obj.name}`
      if (!replayMap.has(key)) {
        extra.push({
          domain,
          key,
          section: legacyKeys.has(key) ? 'legacy' : 'sync',
          ...obj,
        })
      }
    }

    for (const obj of replayObjects) {
      const key = `${obj.type}:${obj.name}`
      const schemaObj = schemaMap.get(key)
      if (!schemaObj) continue
      const driftId = `${domain}:${obj.type}:${obj.name}`
      const section = legacyKeys.has(key) ? 'legacy' : 'sync'
      if (obj.type === 'table') {
        const replayCols = readTableColumns(replayDb, obj.name)
        const schemaCols = readTableColumns(schemaDb, schemaObj.name)
        if (!isDeepStrictEqual(replayCols, schemaCols)) {
          drift.push({
            domain,
            key,
            driftId,
            section,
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
            section,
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

    const syncObjects = replayObjects
      .filter((obj) => !legacyKeys.has(`${obj.type}:${obj.name}`))
      .map((obj) => ({ domain, key: `${obj.type}:${obj.name}`, ...obj }))

    return { domain, missing, extra, drift, syncObjects, legacyKeys }
  } finally {
    replayDb.close()
    schemaDb.close()
    legacyDb.close()
  }
}

export function loadKnownDrift(root) {
  const filePath = path.join(root, 'scripts/domain-schema-known-drift.json')
  if (!fs.existsSync(filePath)) {
    throw new Error(`known drift manifest missing: ${filePath}`)
  }
  const parsed = JSON.parse(fs.readFileSync(filePath, 'utf8'))
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(`[invalid-known-drift] known drift manifest must be a JSON object: ${filePath}`)
  }
  for (const [driftId, entry] of Object.entries(parsed)) {
    if (!KNOWN_DRIFT_KEY_RE.test(driftId)) {
      throw new Error(
        `[invalid-known-drift] invalid key "${driftId}" (expected <domain>:<table|index|trigger|view>:<name>)`,
      )
    }
    if (!entry || typeof entry !== 'object' || Array.isArray(entry)) {
      throw new Error(`[invalid-known-drift] entry "${driftId}" must be a JSON object`)
    }
    if (typeof entry.reason !== 'string' || entry.reason.trim().length === 0) {
      throw new Error(`[invalid-known-drift] entry "${driftId}" requires a non-empty string "reason"`)
    }
    if (typeof entry.followup !== 'string' || entry.followup.trim().length === 0) {
      throw new Error(`[invalid-known-drift] entry "${driftId}" requires a non-empty string "followup"`)
    }
    const keyType = driftId.split(':')[1]
    if (!entry.fingerprint || typeof entry.fingerprint !== 'object' || Array.isArray(entry.fingerprint)) {
      throw new Error(`[invalid-known-drift] entry "${driftId}" requires an object "fingerprint"`)
    }
    if (entry.fingerprint.kind !== keyType) {
      throw new Error(
        `[invalid-known-drift] entry "${driftId}" fingerprint.kind="${String(entry.fingerprint.kind)}" does not match key type "${keyType}"`,
      )
    }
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
    syncObjects: diff.syncObjects,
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

export function buildUpdatedSchemaContent(existingText, domain, syncObjects) {
  const { hasSyncMarker, legacyText } = splitSchemaSections(existingText, domain)
  if (syncObjects.length === 0 && !hasSyncMarker) {
    return existingText
  }

  const newHeader = headerLineForDomain(domain)
  const syncMarker = syncMarkerLineForDomain(domain)

  const normalizedLegacy = legacyText.replace(/\r\n/g, '\n')
  const firstNewline = normalizedLegacy.indexOf('\n')
  let updatedLegacy = normalizedLegacy
  if (firstNewline >= 0) {
    const firstLine = normalizedLegacy.slice(0, firstNewline)
    if (
      firstLine.startsWith('-- Generated from schema.sql plus production snapshot fallback') ||
      firstLine.startsWith('-- Legacy snapshot')
    ) {
      updatedLegacy = newHeader + normalizedLegacy.slice(firstNewline)
    }
  } else if (
    normalizedLegacy.startsWith('-- Generated from schema.sql plus production snapshot fallback') ||
    normalizedLegacy.startsWith('-- Legacy snapshot')
  ) {
    updatedLegacy = newHeader
  }

  const trimmedLegacy = updatedLegacy.replace(/\n+$/, '')
  if (syncObjects.length === 0) {
    return `${trimmedLegacy}\n`
  }

  const ddlBlock = syncObjects.map((obj) => formatAppendedDdl(obj.sql)).join('\n\n')
  return `${trimmedLegacy}\n\n${syncMarker}\n\n${ddlBlock}\n`
}

function formatParityFailures(evaluations, mode) {
  const lines = []
  let hasSyncBlockIssue = false
  let hasLegacyIssue = false
  let hasStaleKnownDrift = false

  for (const ev of evaluations) {
    if (mode === 'check') {
      for (const obj of ev.missing) {
        hasSyncBlockIssue = true
        lines.push(
          `[missing] domain=${ev.domain} section=sync type=${obj.type} name=${obj.name} (in migrations replay, missing in domain-schemas/${ev.domain}.sql)`,
        )
      }
    }
    for (const obj of ev.extra) {
      if (mode === 'write' && obj.section === 'sync') continue
      if (obj.section === 'legacy') hasLegacyIssue = true
      else hasSyncBlockIssue = true
      lines.push(
        `[extra] domain=${ev.domain} section=${obj.section} type=${obj.type} name=${obj.name} (in domain-schemas/${ev.domain}.sql ${obj.section} section, not in migrations replay)`,
      )
    }
    for (const item of ev.unregisteredDrift) {
      if (mode === 'write' && item.section === 'sync') continue
      if (item.section === 'legacy') hasLegacyIssue = true
      else hasSyncBlockIssue = true
      lines.push(
        `[drift] domain=${ev.domain} section=${item.section} type=${item.type} name=${item.name} id=${item.driftId} (unregistered drift in ${item.section} section)`,
      )
    }
    for (const item of ev.fingerprintMismatch) {
      if (mode === 'write' && item.section === 'sync') continue
      if (item.section === 'legacy') hasLegacyIssue = true
      else hasSyncBlockIssue = true
      lines.push(
        `[drift-fingerprint-mismatch] domain=${ev.domain} section=${item.section} type=${item.type} name=${item.name} id=${item.driftId} (actual drift in ${item.section} section differs from domain-schema-known-drift.json fingerprint)`,
      )
    }
    for (const item of ev.staleKnownDrift) {
      hasStaleKnownDrift = true
      lines.push(
        `[stale-known-drift] domain=${ev.domain} id=${item.driftId} (drift no longer exists; remove this entry from worker/scripts/domain-schema-known-drift.json)`,
      )
    }
  }

  if (hasSyncBlockIssue) lines.push(`Hint: ${SYNC_BLOCK_FIX_HINT}`)
  if (hasLegacyIssue) lines.push(`Hint: ${LEGACY_SECTION_FIX_HINT}`)
  if (hasStaleKnownDrift) lines.push(`Hint: ${STALE_KNOWN_DRIFT_HINT}`)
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

  const evaluations = targetDomains.map((domain) => {
    const diff = diffDomain(opts.root, domain)
    return evaluateDomainParity(diff, knownDrift)
  })

  if (opts.check) {
    const failures = formatParityFailures(evaluations, 'check')
    if (failures.length > 0) {
      for (const line of failures) console.error(line)
      process.exit(1)
    }
    for (const ev of evaluations) {
      console.log(`${ev.domain}: ok (missing=0 extra=0 drift=0)`)
    }
    return
  }

  const blocking = formatParityFailures(evaluations, 'write')
  if (blocking.length > 0) {
    for (const line of blocking) console.error(line)
    process.exit(1)
  }

  for (const ev of evaluations) {
    const schemaPath = path.join(opts.root, 'domain-schemas', `${ev.domain}.sql`)
    const existing = fs.readFileSync(schemaPath, 'utf8')
    const updated = buildUpdatedSchemaContent(existing, ev.domain, ev.syncObjects)
    if (updated === existing) {
      console.log(`${ev.domain}: up-to-date (synced=${ev.syncObjects.length})`)
      continue
    }
    fs.writeFileSync(schemaPath, updated, 'utf8')
    const counts = { table: 0, index: 0, trigger: 0, view: 0 }
    for (const obj of ev.syncObjects) {
      counts[obj.type] = (counts[obj.type] ?? 0) + 1
    }
    console.log(
      `${ev.domain}: synced total=${ev.syncObjects.length} (table=${counts.table} index=${counts.index} trigger=${counts.trigger} view=${counts.view})`,
    )
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  try {
    main(process.argv.slice(2))
  } catch (err) {
    console.error(err instanceof Error ? err.message : String(err))
    process.exit(1)
  }
}
