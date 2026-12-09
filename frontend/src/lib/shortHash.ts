export interface ShortHashOptions {
  head?: number
  tail?: number
  minLength?: number
}

/**
 * 縮寫長識別碼（如 64 字元 SHA、L4 計畫 ID、88 字元 Cohort Slug）：
 * 超過 minLength 才縮寫成 `前 head…後 tail`，完整原文交給複製按鈕與 title/aria-label 保留。
 */
export function abbreviateIdentifier(
  raw: string | null | undefined,
  options: ShortHashOptions = {},
): string {
  if (raw == null) return '—'
  const text = String(raw).trim()
  if (!text) return '—'
  const head = options.head ?? 8
  const tail = options.tail ?? 5
  const minLength = options.minLength ?? head + tail + 4
  if (text.length <= minLength) return text
  return `${text.substring(0, head)}…${text.substring(text.length - tail)}`
}
