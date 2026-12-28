/**
 * premarketOptionalSources.ts — Card #1018 SPEC §G shared helpers.
 *
 * Canonical names, zh-TW labels, KV status key, and daily-deduped Discord alert
 * for the 3 relaxed premarket optional sources (us-leading, taifex-night, news-headlines).
 *
 * Only these 3 sources are relaxed past the configured deadline (default 08:00 TW in
 * trading:config.premarket.optionalSourcesDeadlineTw). L3 seal, screener completion,
 * market risk, and controller availability remain strictly fail-closed.
 */
import type { Bindings } from '../types'
import { sendDiscordNotification } from './discordWebhook'

export type PremarketOptionalSource = 'us-leading' | 'taifex-night' | 'news-headlines'

export const PREMARKET_OPTIONAL_SOURCES: readonly PremarketOptionalSource[] = Object.freeze([
  'us-leading',
  'taifex-night',
  'news-headlines',
])

export const PREMARKET_OPTIONAL_SOURCE_LABELS: Record<PremarketOptionalSource, string> = {
  'us-leading': '美股',
  'taifex-night': '夜盤',
  'news-headlines': '新聞',
}

export interface PremarketMissingSourcesRecord {
  date: string
  missing_sources: PremarketOptionalSource[]
  deadline_tw: string
  cutoff: string
  context_hash: string
}

export function premarketMissingSourcesKvKey(date: string): string {
  return `premarket:missing_sources:${date}`
}

export function normalizePremarketMissingSources(raw: unknown): PremarketOptionalSource[] {
  if (!Array.isArray(raw)) return []
  const allowed = new Set<string>(PREMARKET_OPTIONAL_SOURCES)
  const out = new Set<PremarketOptionalSource>()
  for (const item of raw) {
    if (typeof item === 'string' && allowed.has(item)) {
      out.add(item as PremarketOptionalSource)
    }
  }
  return [...out].sort()
}

export function formatPremarketMissingSourcesLabel(sources: readonly PremarketOptionalSource[]): string | null {
  const normalized = normalizePremarketMissingSources(sources)
  if (normalized.length === 0) return null
  return `資料缺：${normalized.map((s) => PREMARKET_OPTIONAL_SOURCE_LABELS[s]).join('、')}`
}

export async function readPremarketMissingSourcesRecord(
  kv: KVNamespace | undefined,
  date: string,
): Promise<PremarketMissingSourcesRecord | null> {
  if (!kv) return null
  try {
    const raw = await kv.get(premarketMissingSourcesKvKey(date), 'json') as PremarketMissingSourcesRecord | null
    if (!raw || raw.date !== date) return null
    const missing = normalizePremarketMissingSources(raw.missing_sources)
    if (missing.length === 0) return null
    return { ...raw, missing_sources: missing }
  } catch {
    return null
  }
}

export async function recordPremarketMissingSourcesAndAlert(
  env: Partial<Bindings>,
  record: PremarketMissingSourcesRecord,
): Promise<{ alerted: PremarketOptionalSource[] }> {
  const missing = normalizePremarketMissingSources(record.missing_sources)
  if (missing.length === 0) return { alerted: [] }
  const label = formatPremarketMissingSourcesLabel(missing) ?? ''
  if (env.KV) {
    await env.KV.put(
      premarketMissingSourcesKvKey(record.date),
      JSON.stringify({ ...record, missing_sources: missing }),
      { expirationTtl: 86400 },
    ).catch(() => {})
  }
  const alerted: PremarketOptionalSource[] = []
  for (const source of missing) {
    const dedupKey = `alert:premarket_missing_source:${record.date}:${source}`
    let shouldSend = true
    if (env.KV) {
      try {
        const existing = await env.KV.get(dedupKey)
        if (existing) {
          shouldSend = false
        } else {
          await env.KV.put(dedupKey, record.cutoff, { expirationTtl: 86400 })
        }
      } catch {
        // KV unavailable: best-effort send alert anyway.
      }
    }
    if (shouldSend) {
      alerted.push(source)
      const sourceLabel = PREMARKET_OPTIONAL_SOURCE_LABELS[source]
      await sendDiscordNotification(
        env.DISCORD_WEBHOOK_URL,
        `⚠️ [盤前降級] ${record.date} 超過期限（${record.deadline_tw}）仍缺「${sourceLabel}」資料，已以現有資料照常產生交易計畫（${label}）`,
      )
    }
  }
  return { alerted }
}
