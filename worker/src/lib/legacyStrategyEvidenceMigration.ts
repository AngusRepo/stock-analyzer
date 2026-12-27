import type { Bindings } from '../types'
import { retainArtifactHardReference, writeEvidenceArtifact } from './artifactLifecycle'
import { sha256Text } from './datasetSnapshots'
import { checkpointLegacyMigration, loadLegacyMigrationCursor } from './legacyMigrationCursor'
import { databaseForDataDomain } from './dataDomainRegistry'

type LegacyStrategyDecisionRow = {
  decision_id: string
  date: string
  symbol: string
  name: string | null
  strategy_id: string
  strategy_version: string
  strategy_status: string
  alpha_bucket: string
  matched: number
  match_score: number | null
  reason_code: string
  context_json: string
  evidence_json: string
  created_at: string
}

function parseJsonObject(raw: string): Record<string, unknown> | null {
  try {
    const value = JSON.parse(raw)
    return value && typeof value === 'object' && !Array.isArray(value)
      ? value as Record<string, unknown>
      : null
  } catch {
    return null
  }
}

function contextPointer(input: {
  contextId: string
  artifactId: string
  r2Key: string
  checksum: string
}): string {
  return JSON.stringify({
    schema_version: 'strategy-context-pointer-v1',
    context_id: input.contextId,
    artifact_id: input.artifactId,
    r2_key: input.r2Key,
    checksum: input.checksum,
  })
}

function evidencePointer(input: {
  originalEvidence: string
  decisionId: string
  artifactId: string
  r2Key: string
  checksum: string
}): string {
  return JSON.stringify({
    // Preserve the hot fields consumed by PIT readiness and diagnostics. The full
    // original remains in the checksum-verified artifact. Never synthesize proof.
    ...Object.fromEntries(Object.entries(parseJsonObject(input.originalEvidence) ?? {})
      .filter(([key]) => [
        'pit_reconstruction', 'feature_ref_diagnostics', 'evaluability',
        'signal_dsl_diagnostics', 'base_gate_diagnostics', 'rejection_diagnostics',
      ].includes(key))),
    schema_version: 'strategy-evidence-pointer-v1',
    decision_id: input.decisionId,
    artifact_id: input.artifactId,
    r2_key: input.r2Key,
    checksum: input.checksum,
  })
}

export async function runLegacyStrategyEvidenceMigration(
  env: Pick<Bindings, 'DB' | 'ARTIFACTS'> & Partial<Bindings>,
  options: { symbolLimit?: number } = {},
): Promise<{
  candidate_contexts: number
  migrated_decisions: number
  artifacts: number
  original_blob_bytes: number
  compact_blob_bytes: number
  backlog_remaining: boolean
}> {
  if (!env.ARTIFACTS) throw new Error('artifact_r2_binding_missing')
  const opsDb = databaseForDataDomain(env, 'ops')
  const learningDb = databaseForDataDomain(env, 'learning')
  const symbolLimit = Math.max(1, Math.min(Math.floor(options.symbolLimit ?? 20), 40))
  const taskName = 'legacy_strategy_evidence_v2'
  const cursor = await loadLegacyMigrationCursor(opsDb, taskName)
  if (cursor?.status === 'complete') {
    return {
      candidate_contexts: 0, migrated_decisions: 0, artifacts: 0,
      original_blob_bytes: 0, compact_blob_bytes: 0, backlog_remaining: false,
    }
  }
  const cursorDate = cursor?.cursor_date ?? ''
  const cursorSymbol = cursor?.cursor_key ?? ''
  const { results } = await learningDb.prepare(`
    WITH candidate_contexts AS (
      SELECT date, symbol
        FROM strategy_decision_log
       WHERE context_id IS NULL
         AND CASE WHEN json_valid(context_json) THEN COALESCE(json_extract(context_json, '$.schema_version'), '') ELSE '' END
             NOT IN ('strategy-context-historical-matrix-projection-v1', 'strategy-context-pointer-v1')
         AND (date > ? OR (date = ? AND symbol > ?))
       GROUP BY date, symbol
       ORDER BY date ASC, symbol ASC
       LIMIT ?
    )
    SELECT d.decision_id, d.date, d.symbol, d.name, d.strategy_id, d.strategy_version,
           d.strategy_status, d.alpha_bucket, d.matched, d.match_score, d.reason_code,
           d.context_json, d.evidence_json, d.created_at
      FROM strategy_decision_log d
      JOIN candidate_contexts c ON c.date=d.date AND c.symbol=d.symbol
     WHERE d.context_id IS NULL
       AND CASE WHEN json_valid(d.context_json) THEN COALESCE(json_extract(d.context_json, '$.schema_version'), '') ELSE '' END
           NOT IN ('strategy-context-historical-matrix-projection-v1', 'strategy-context-pointer-v1')
     ORDER BY d.date ASC, d.symbol ASC, d.strategy_id ASC, d.decision_id ASC
  `).bind(cursorDate, cursorDate, cursorSymbol, symbolLimit).all<LegacyStrategyDecisionRow>()
  const rows = results ?? []
  if (!rows.length) {
    await checkpointLegacyMigration(opsDb, { taskName, status: 'complete' })
    return {
      candidate_contexts: 0, migrated_decisions: 0, artifacts: 0,
      original_blob_bytes: 0, compact_blob_bytes: 0, backlog_remaining: false,
    }
  }
  const contextKeys = [...new Set(rows.map((row) => `${row.date}:${row.symbol}`))]
  const groupedByDate = new Map<string, LegacyStrategyDecisionRow[]>()
  for (const row of rows) {
    const group = groupedByDate.get(row.date) ?? []
    group.push(row)
    groupedByDate.set(row.date, group)
  }

  let artifacts = 0
  let migratedDecisions = 0
  let originalBlobBytes = 0
  let compactBlobBytes = 0
  for (const [date, dateRows] of groupedByDate) {
    const contexts = new Map<string, {
      date: string
      symbol: string
      context_hash: string
      context_json: string
    }>()
    for (const row of dateRows) {
      const contextHash = await sha256Text(row.context_json)
      contexts.set(`${row.symbol}:${contextHash}`, {
        date: row.date,
        symbol: row.symbol,
        context_hash: contextHash,
        context_json: row.context_json,
      })
    }
    const first = dateRows[0]
    const last = dateRows[dateRows.length - 1]
    const artifact = await writeEvidenceArtifact({ ...env, DB: opsDb }, {
      domain: 'legacy_strategy_decision_evidence',
      businessDate: date,
      producerRunId: `legacy-strategy:${date}:${first.decision_id}:${last.decision_id}`,
      retentionClass: 'ten_year_cold_archive',
      schemaVersion: 'legacy-strategy-decision-evidence-v2',
      payload: {
        contexts: [...contexts.values()],
        decisions: dateRows.map((row) => ({
          decision_id: row.decision_id,
          date: row.date,
          symbol: row.symbol,
          name: row.name,
          strategy_id: row.strategy_id,
          strategy_version: row.strategy_version,
          strategy_status: row.strategy_status,
          alpha_bucket: row.alpha_bucket,
          matched: row.matched,
          match_score: row.match_score,
          reason_code: row.reason_code,
          evidence_json: row.evidence_json,
          created_at: row.created_at,
        })),
      },
      rowCount: dateRows.length,
      metadata: {
        migration: 'legacy_strategy_decision_hot_json',
        exact_context_count: contexts.size,
        source_rows_preserved: true,
      },
    })
    artifacts += 1

    const contextIdByKey = new Map<string, string>()
    for (const context of contexts.values()) {
      const digest = context.context_hash.replace(/^sha256:/, '').slice(0, 16)
      contextIdByKey.set(`${context.symbol}:${context.context_hash}`, `strategy-context:${context.date}:${context.symbol}:${digest}`)
    }
    const usedContexts = new Set<string>()
    const updateStatements: D1PreparedStatement[] = []
    for (const row of dateRows) {
      const contextHash = await sha256Text(row.context_json)
      const contextId = contextIdByKey.get(`${row.symbol}:${contextHash}`)
      if (!contextId) throw new Error(`legacy_strategy_context_id_missing:${row.decision_id}`)
      const compactContext = contextPointer({
        contextId,
        artifactId: artifact.artifact_id,
        r2Key: artifact.r2_key,
        checksum: artifact.checksum,
      })
      const compactEvidence = evidencePointer({
        originalEvidence: row.evidence_json,
        decisionId: row.decision_id,
        artifactId: artifact.artifact_id,
        r2Key: artifact.r2_key,
        checksum: artifact.checksum,
      })
      const compactBytes = new TextEncoder().encode(compactContext + compactEvidence).length
      const originalBytes = new TextEncoder().encode(row.context_json + row.evidence_json).length
      if (compactBytes >= originalBytes) continue
      originalBlobBytes += originalBytes
      compactBlobBytes += compactBytes
      usedContexts.add(contextId)
      updateStatements.push(learningDb.prepare(`
        UPDATE strategy_decision_log
           SET context_json=?, evidence_json=?, context_id=?, evidence_artifact_id=?
         WHERE decision_id=?
           AND context_id IS NULL
           AND context_json=? AND evidence_json=?
      `).bind(
        compactContext,
        compactEvidence,
        contextId,
        artifact.artifact_id,
        row.decision_id,
        row.context_json,
        row.evidence_json,
      ))
    }
    const contextStatements: D1PreparedStatement[] = []
    for (const context of contexts.values()) {
      const digest = context.context_hash.replace(/^sha256:/, '').slice(0, 16)
      const contextId = `strategy-context:${context.date}:${context.symbol}:${digest}`
      if (!usedContexts.has(contextId)) continue
      const parsed = parseJsonObject(context.context_json)
      const candidate = parseJsonObject(JSON.stringify(parsed?.candidate ?? null))
      const rawSignals = parseJsonObject(JSON.stringify(candidate?.raw_signals ?? null)) ?? {}
      if (parsed?.score_v2 !== undefined) rawSignals.score_v2 = parsed.score_v2
      contextStatements.push(learningDb.prepare(`
        INSERT OR IGNORE INTO strategy_candidate_contexts (
          context_id, date, symbol, context_hash, raw_signals_json,
          current_price, industry, artifact_id, r2_key, checksum, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `).bind(
        contextId,
        context.date,
        context.symbol,
        context.context_hash,
        JSON.stringify(rawSignals),
        candidate?.current_price ?? null,
        candidate?.industry ?? null,
        artifact.artifact_id,
        artifact.r2_key,
        artifact.checksum,
        first.created_at,
      ))
    }
    for (let offset = 0; offset < contextStatements.length; offset += 50) {
      await learningDb.batch(contextStatements.slice(offset, offset + 50))
    }

    if (updateStatements.length) await retainArtifactHardReference(opsDb, {
      artifactId: artifact.artifact_id,
      ownerType: 'strategy_decision_evidence_batch',
      ownerId: artifact.artifact_id,
    })

    for (let offset = 0; offset < updateStatements.length; offset += 50) {
      const batch = updateStatements.slice(offset, offset + 50)
      const updated = await learningDb.batch(batch)
      const changed = updated.reduce((total, result) => total + Number(result.meta?.changes ?? 0), 0)
      if (changed !== batch.length) {
        // Leave the cursor unchanged so concurrent source edits are re-read.
        // Already compacted rows are skipped on retry, without losing evidence.
        throw new Error(`legacy_strategy_source_changed:${changed}/${batch.length}`)
      }
    }
    migratedDecisions += updateStatements.length
  }

  const lastRow = rows[rows.length - 1]
  const backlogRemaining = contextKeys.length === symbolLimit
  await checkpointLegacyMigration(opsDb, {
    taskName,
    status: backlogRemaining ? 'running' : 'complete',
    cursorDate: lastRow.date,
    cursorKey: lastRow.symbol,
    scannedRows: rows.length,
    archivedRows: migratedDecisions,
  })
  return {
    candidate_contexts: contextKeys.length,
    migrated_decisions: migratedDecisions,
    artifacts,
    original_blob_bytes: originalBlobBytes,
    compact_blob_bytes: compactBlobBytes,
    backlog_remaining: backlogRemaining,
  }
}

// ── Card #954 (P1 learning Batch 6): PG-native SQL & cross-batch locks (additive; D1 unchanged) ──
//
// Cross-batch shared per-date 64-bit advisory lock (aligned byte-for-byte with PR #930 & PR #937):
//   `learning:strategy_decision_grid_repair:<date>`
// Shared writers on `learning.strategy_decision_log`:
//   - worker/src/lib/strategyLearning.ts (954-b2 / PR #930: decision upsert, grid repair, V5 rebuild)
//   - worker/src/lib/strategyNeutralRelabel.ts (954-b3 / PR #937: 2 UPDATE stmts)
//   - worker/src/lib/legacyStrategyEvidenceMigration.ts (954-b6 — this file: content-checked UPDATE)
//
// Callers execute inside the PG transaction BEFORE updating `learning.strategy_decision_log`:
//   1. LEGACY_STRATEGY_EVIDENCE_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. LEGACY_STRATEGY_EVIDENCE_LOCK_GRID_REPAIR_PG_SQL (bound to `date` in ascending order)
//   3. LEGACY_STRATEGY_EVIDENCE_ROW_LOCK_DECISION_PG_SQL (`FOR UPDATE` row lock before content-checked UPDATE)
//   4. LEGACY_STRATEGY_EVIDENCE_INSERT_CONTEXT_PG_SQL / LEGACY_STRATEGY_EVIDENCE_UPDATE_DECISION_PG_SQL

export const LEGACY_STRATEGY_EVIDENCE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const LEGACY_STRATEGY_EVIDENCE_LOCK_GRID_REPAIR_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:strategy_decision_grid_repair:' || $1::text, 0))"

export const LEGACY_STRATEGY_EVIDENCE_ROW_LOCK_DECISION_PG_SQL = `
SELECT decision_id
  FROM learning.strategy_decision_log
 WHERE decision_id = $1
 FOR UPDATE
`.trim()

// The cursor and LIMIT sit in the CTE, so the scan walks the (date, symbol, ...) unique index from the cursor and
// stops after $4 contexts: `context_json` is parsed once per row read. A materialized "eligible" CTE without the
// cursor would parse the whole table on every call. $1 and $2 are the same cursor date (D1 binds it twice).
export const LEGACY_STRATEGY_EVIDENCE_CANDIDATES_PG_SQL = `
WITH candidate_contexts AS MATERIALIZED (
  SELECT d.date, d.symbol, ARRAY_AGG(d.decision_id) AS decision_ids
    FROM learning.strategy_decision_log d
   WHERE d.context_id IS NULL
     AND d.date >= $1
     AND (d.date, d.symbol) > ($2, $3)
     AND CASE
           WHEN sv_compat.json_valid(d.context_json)
           THEN COALESCE(d.context_json::jsonb ->> 'schema_version', '')
           ELSE ''
         END NOT IN ('strategy-context-historical-matrix-projection-v1', 'strategy-context-pointer-v1')
   GROUP BY d.date, d.symbol
   ORDER BY d.date ASC, d.symbol ASC
   LIMIT $4
)
SELECT e.decision_id, e.date, e.symbol, e.name, e.strategy_id, e.strategy_version,
       e.strategy_status, e.alpha_bucket, e.matched, e.match_score, e.reason_code,
       e.context_json, e.evidence_json, e.created_at
  FROM candidate_contexts c
 CROSS JOIN LATERAL unnest(c.decision_ids) AS u(decision_id)
  JOIN learning.strategy_decision_log e ON e.decision_id = u.decision_id
 ORDER BY e.date ASC, e.symbol ASC, e.strategy_id ASC, e.decision_id ASC
`.trim()

export const LEGACY_STRATEGY_EVIDENCE_UPDATE_DECISION_PG_SQL = `
UPDATE learning.strategy_decision_log
   SET context_json = $1,
       evidence_json = $2,
       context_id = $3,
       evidence_artifact_id = $4
 WHERE decision_id = $5
   AND context_id IS NULL
   AND context_json = $6
   AND evidence_json = $7
`.trim()

export const LEGACY_STRATEGY_EVIDENCE_INSERT_CONTEXT_PG_SQL = `
INSERT INTO learning.strategy_candidate_contexts (
  context_id, date, symbol, context_hash, raw_signals_json,
  current_price, industry, artifact_id, r2_key, checksum, created_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT DO NOTHING
`.trim()
