import { useEffect, useState } from 'react'
import { Check, Copy } from 'lucide-react'
import { abbreviateIdentifier, type ShortHashOptions } from '@/lib/shortHash'

interface ShortHashCopyProps extends ShortHashOptions {
  value: string | null | undefined
  prefix?: string
  className?: string
}

/** 長 SHA / Plan ID / Cohort Slug 縮寫＋一鍵複製元件（可跨 /pipeline 與 /model-pool 複用）。 */
export function ShortHashCopy({
  value,
  prefix,
  head = 8,
  tail = 5,
  minLength,
  className = '',
}: ShortHashCopyProps) {
  const [copied, setCopied] = useState(false)
  const full = value == null ? '' : String(value).trim()
  const shortText = abbreviateIdentifier(full, { head, tail, minLength })

  useEffect(() => {
    if (!copied) return
    const id = window.setTimeout(() => setCopied(false), 1800)
    return () => window.clearTimeout(id)
  }, [copied])

  if (!full) {
    return <span className={`sv-num text-muted-foreground ${className}`}>—</span>
  }

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(full)
      setCopied(true)
    } catch {
      setCopied(false)
    }
  }

  return (
    <button
      type="button"
      onClick={() => { void handleCopy() }}
      title={`${prefix ? `${prefix} ` : ''}${full}（點一下複製完整字串）`}
      aria-label={`複製${prefix ?? '識別碼'} ${full}`}
      className={`inline-flex items-center gap-1 rounded border border-border bg-muted/40 px-1.5 py-0.5 sv-num text-xs text-foreground/90 transition-colors hover:border-primary/40 hover:bg-muted ${className}`}
    >
      {prefix && <span className="text-muted-foreground">{prefix}</span>}
      <span>{shortText}</span>
      {copied ? (
        <span className="inline-flex items-center gap-0.5 text-ok">
          <Check className="h-3 w-3" aria-hidden="true" />
          已複製
        </span>
      ) : (
        <Copy className="h-3 w-3 text-muted-foreground" aria-hidden="true" />
      )}
    </button>
  )
}
