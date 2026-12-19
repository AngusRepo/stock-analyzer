import type { Bindings } from '../types'
import { controllerFetch } from './controllerClient'
import { twToday } from './dateUtils'
import { opsCorrelationHeaders } from './opsRuntimeScope'

export const MOPS_OPENAPI_ARCHIVE_TASK = 'mops-openapi-archive'
export const MOPS_OPENAPI_ARCHIVE_RUN_ID_PATTERN = /^mops-openapi-archive-\d{4}-\d{2}-\d{2}-[a-f0-9]{8,32}$/

const HOLIDAY_LOOKBACK_DAYS = 14

export function buildMopsOpenapiArchiveRunId(
  runDate: string,
  entropy = crypto.randomUUID().replaceAll('-', '').slice(0, 16),
): string {
  const runId = `${MOPS_OPENAPI_ARCHIVE_TASK}-${runDate}-${entropy.toLowerCase()}`
  if (!MOPS_OPENAPI_ARCHIVE_RUN_ID_PATTERN.test(runId)) {
    throw new Error('invalid mops-openapi-archive run_id components')
  }
  return runId
}

function isoDateOffset(baseDate: string, deltaDays: number): string {
  const ms = Date.parse(`${baseDate}T00:00:00Z`) + deltaDays * 86_400_000
  return new Date(ms).toISOString().slice(0, 10)
}

/** Read KV `holiday:YYYY-MM-DD` entries (same single calendar owner as schedulerPolicy) for gap & D-1 checks. */
export async function loadRecentTaiwanHolidaysFromKv(
  kv: KVNamespace | undefined,
  runDate: string,
  lookbackDays = HOLIDAY_LOOKBACK_DAYS,
): Promise<string[]> {
  if (!kv) return []
  const candidates = Array.from({ length: lookbackDays + 1 }, (_, i) => isoDateOffset(runDate, -i))
  const hits = await Promise.all(
    candidates.map(async (day) => {
      const value = await kv.get(`holiday:${day}`).catch(() => null)
      return value != null && String(value).trim() !== '' ? day : null
    }),
  )
  return hits.filter((day): day is string => day !== null).sort()
}

function detailError(text: string): string {
  try {
    const detail = (JSON.parse(text) as { detail?: unknown })?.detail
    if (detail && typeof detail === 'object' && typeof (detail as { error?: unknown }).error === 'string') {
      return (detail as { error: string }).error
    }
  } catch {
    // Non-JSON error bodies fall back to raw prefix.
  }
  return text.slice(0, 200)
}

/**
 * Daily TW 00:40 write-once GCS archive of TWSE/TPEx MOPS OpenAPI snapshots (#617)
 * and previous-trading-day mopsfin dividend CSVs (#595).
 * Any endpoint error or trading-day gap fails the task loudly (never swallowed).
 */
export async function runMopsOpenapiArchive(env: Bindings, runDate?: string): Promise<string> {
  if (!env.ML_CONTROLLER_URL) throw new Error('ML_CONTROLLER_URL not set')
  if (runDate && !/^\d{4}-\d{2}-\d{2}$/.test(runDate)) {
    throw new Error(`failed: mops-openapi-archive invalid run_date=${runDate}`)
  }
  const resolvedRunDate = runDate ?? twToday()
  const runId = buildMopsOpenapiArchiveRunId(resolvedRunDate)
  const holidays = await loadRecentTaiwanHolidaysFromKv(env.KV, resolvedRunDate)

  let resp: Response
  try {
    resp = await controllerFetch(env, '/archive/mops-openapi/run', {
      method: 'POST',
      headers: opsCorrelationHeaders(),
      jsonBody: {
        run_id: runId,
        run_date: resolvedRunDate,
        holidays,
        capture_mode: 'scheduled',
      },
      timeoutMs: 90_000,
    })
  } catch (error) {
    throw new Error(
      `failed: mops-openapi-archive controller error run_id=${runId}: ${error instanceof Error ? error.message : String(error)}`,
    )
  }

  const text = await resp.text().catch(() => '')
  if (!resp.ok) {
    throw new Error(
      `failed: mops-openapi-archive controller HTTP ${resp.status} run_id=${runId} reason=${detailError(text)}`,
    )
  }

  let body: Record<string, unknown>
  try {
    body = text ? (JSON.parse(text) as Record<string, unknown>) : {}
  } catch {
    throw new Error(`failed: mops-openapi-archive controller returned non-json run_id=${runId}`)
  }

  const summary = typeof body.summary === 'string' && body.summary.trim()
    ? body.summary.trim()
    : 'twse=unknown tpex=unknown'
  const status = String(body.status ?? 'error')
  const gaps = Array.isArray(body.gaps) ? body.gaps.map(String) : []

  if (status !== 'ok' || gaps.length > 0 || /\berror:/.test(summary) || /\bgap:/.test(summary)) {
    throw new Error(`failed: mops-openapi-archive run_id=${runId} ${summary}`)
  }

  return `mops-openapi-archive run_id=${runId} ${summary}`
}
