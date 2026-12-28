/**
 * discordWebhook.ts — Pure Discord webhook delivery helper (no D1 / system_logs imports).
 *
 * Kept separate from notify.ts so read-only workers (e.g. monitoring_worker) and
 * native-paper modules can reference Discord webhook helpers without pulling in
 * notify.ts's D1 `system_logs` write path (see scripts/cloudsql owner_matrix_ops.csv).
 */
import { capturePaperNotification, paperExecutionFetch } from './paperExecutionScope'

export const DISCORD_WEBHOOK_TIMEOUT_MS = 5_000

export async function sendDiscordNotification(
  webhookUrl: string | undefined,
  message: string,
  options?: { timeoutMs?: number },
): Promise<boolean> {
  if (capturePaperNotification('discord', message)) return true
  if (!webhookUrl) return false
  const timeoutMs = options?.timeoutMs ?? DISCORD_WEBHOOK_TIMEOUT_MS
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), timeoutMs)
  try {
    const response = await paperExecutionFetch(webhookUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ content: message }),
      signal: controller.signal,
    })
    return response.ok
  } catch (e) {
    console.warn(`[Discord] webhook failed: ${e}`)
    return false
  } finally {
    clearTimeout(timer)
  }
}
