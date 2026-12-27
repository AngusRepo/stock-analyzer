import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { writeSystemLog } from './notify'
import {
  claimOperatorAlertKeys, operatorAlertEventKey, recordOperatorAlertNotSent, recordOperatorAlertResult, sendOperatorAlertBestEffort,
} from './operatorAlert'

// NEW-47 / W0-4: any change to a champion pointer or the ensemble pointer is reported once,
// after the close, whoever made it. Seven days of lookback cover weekends and holidays; the
// message itself is the dedupe key, so a change seen on several runs is logged once. Fourteen
// days outlast the longest market closure (Lunar New Year); the dedupe makes the margin free.
const SOURCE = 'pointer-change'
const LOOKBACK = '-14 days'

type Change = { pointer: string; artifact_id: string | null; version: string | null; promoted_at: string; reason: string | null }

export async function alertPointerChanges(env: Bindings): Promise<{ changes: number; logged: number }> {
  const learning = databaseForDataDomain(env, 'learning')
  const champions = await learning.prepare(`
    SELECT 'champion:' || model_name AS pointer, champion_artifact_id AS artifact_id, champion_version AS version,
           promoted_at, promotion_reason AS reason
      FROM model_champion_pointers
     WHERE promoted_at >= datetime('now', ?) OR updated_at >= datetime('now', ?)`).bind(LOOKBACK, LOOKBACK).all<Change>()
  const ensemble = await learning.prepare(`
    SELECT 'ensemble' AS pointer, artifact_id, payload_checksum AS version, promoted_at, promotion_reason AS reason
      FROM active8_ensemble_pointer_v1
     WHERE singleton_id = 1 AND promoted_at >= datetime('now', ?)`).bind(LOOKBACK).all<Change>()
  const changes = [...(champions.results ?? []), ...(ensemble.results ?? [])]
  const ops = databaseForDataDomain(env, 'ops')
  let logged = 0
  const alerts: { key: string; message: string; retryOnly: boolean }[] = []
  for (const change of changes) {
    const message = `pointer changed: ${change.pointer} -> ${change.artifact_id ?? 'null'} (${change.version ?? 'null'}) at ${change.promoted_at}`
    const seen = await ops.prepare('SELECT 1 AS seen FROM system_logs WHERE cron_name = ? AND message = ? LIMIT 1')
      .bind(SOURCE, message).first<{ seen: number }>()
    // A change logged on an earlier run is re-alerted only when that alert failed to send.
    alerts.push({ key: await operatorAlertEventKey(SOURCE, message), message, retryOnly: Boolean(seen) })
    if (seen) continue
    console.warn('[PointerChange] ' + message)
    await writeSystemLog(ops, 'warn', SOURCE, message, change)
    logged += 1
  }
  // ALERT-CH: one operator alert for every change due this run (a cutover moves several champions at
  // once; one message per change would hit the channel's rate limit). The claim is written before the
  // send, so the guard's timeout firing mid-send leaves the change due for the next run, never lost.
  const { due, deferred } = await claimOperatorAlertKeys(env, alerts)
  if (deferred.length > 0) {
    await recordOperatorAlertNotSent(env, SOURCE, 'not_sent:deferred', `${deferred.length} pointer change alert(s) not claimed`)
      .catch(() => {})
  }
  if (due.length > 0) {
    const lines = alerts.filter((alert) => due.some((entry) => entry.key === alert.key)).map((alert) => alert.message)
    const result = await sendOperatorAlertBestEffort(env, SOURCE,
      lines.length === 1 ? lines[0] : `${lines.length} pointer changes:\n${lines.join('\n')}`)
    await recordOperatorAlertResult(env, due, result)
  }
  return { changes: changes.length, logged }
}

/** For the post-close task: never throws and never holds the dispatch longer than timeoutMs. */
export async function alertPointerChangesGuarded(env: Bindings, timeoutMs = 10_000) {
  let timer: ReturnType<typeof setTimeout> | undefined
  const timeout = new Promise<null>((resolve) => { timer = setTimeout(() => resolve(null), timeoutMs) })
  try {
    return await Promise.race([alertPointerChanges(env), timeout])
  } catch (error) {
    console.warn('[PointerChange] check failed: ' + String(error))
    return null
  } finally { clearTimeout(timer) }
}

// ── Card #954 (P1 learning Batch 5): PG-native SQL (additive; D1 unchanged) ──

export const POINTER_CHANGE_ALERT_CHAMPIONS_PG_SQL = `
SELECT 'champion:' || model_name AS pointer,
       champion_artifact_id AS artifact_id,
       champion_version AS version,
       promoted_at,
       promotion_reason AS reason
  FROM learning.model_champion_pointers
 WHERE promoted_at >= sv_compat.sqlite_datetime(to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $1)
    OR updated_at >= sv_compat.sqlite_datetime(to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $2)
`.trim()

export const POINTER_CHANGE_ALERT_ENSEMBLE_PG_SQL = `
SELECT 'ensemble' AS pointer,
       artifact_id,
       payload_checksum AS version,
       promoted_at,
       promotion_reason AS reason
  FROM learning.active8_ensemble_pointer_v1
 WHERE singleton_id = 1
   AND promoted_at >= sv_compat.sqlite_datetime(to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $1)
`.trim()

export const POINTER_CHANGE_ALERT_SEEN_LOG_PG_SQL = `
SELECT 1 AS seen
  FROM ops.system_logs
 WHERE cron_name = $1
   AND message = $2
 ORDER BY id ASC
 LIMIT 1
`.trim()
