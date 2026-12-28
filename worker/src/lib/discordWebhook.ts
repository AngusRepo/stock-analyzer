/**
 * discordWebhook.ts — Pure Discord webhook delivery helper (no D1 / system_logs imports).
 *
 * Kept separate from notify.ts so read-only workers (e.g. monitoring_worker) and
 * native-paper modules can reference Discord webhook helpers without pulling in
 * notify.ts's D1 `system_logs` write path (see scripts/cloudsql owner_matrix_ops.csv).
 */
import { capturePaperNotification, paperExecutionFetch } from './paperExecutionScope'

export async function sendDiscordNotification(
  webhookUrl: string | undefined,
  message: string,
): Promise<boolean> {
  if (capturePaperNotification('discord', message)) return true
  if (!webhookUrl) return false
  try {
    const response = await paperExecutionFetch(webhookUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ content: message }),
    })
    return response.ok
  } catch (e) {
    console.warn(`[Discord] webhook failed: ${e}`)
    return false
  }
}
