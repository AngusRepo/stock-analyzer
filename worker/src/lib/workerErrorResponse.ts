import type { Context } from 'hono'
import { isD1CapacityError } from './d1CapacityErrors'

export function workerErrorResponse(err: Error, c: Context): Response {
  if ('getResponse' in err && typeof (err as { getResponse?: unknown }).getResponse === 'function') {
    return (err as { getResponse: () => Response }).getResponse()
  }
  const message = err instanceof Error ? err.message : String(err ?? '')
  const transient = isD1CapacityError(message)
  console.error('[worker-error]', c.req.method, c.req.path, message)

  const isAdmin = c.req.path.startsWith('/api/admin/')
  const error = isAdmin
    ? message.slice(0, 300)
    : (transient ? 'service_temporarily_unavailable' : 'internal_error')

  if (transient) {
    c.header('Retry-After', '30')
    return c.json({ success: false, error, transient: true }, 503)
  }
  return c.json({ success: false, error, transient: false }, 500)
}
