import type { Context, Next } from 'hono'
import type { Bindings, Variables } from '../types'

type AppContext = Context<{ Bindings: Bindings; Variables: Variables }>

function isLocalAuthBypass(c: AppContext): boolean {
  const enabled = String((c.env as any).LOCAL_AUTH_BYPASS ?? '').trim() === '1'
  const environment = String((c.env as any).ENVIRONMENT ?? 'development').trim().toLowerCase()
  return enabled && environment !== 'production'
}

function localDevPayload(): Record<string, unknown> {
  return {
    sub: '1',
    email: 'local@stockvision.dev',
    name: 'Local Dev',
    role: 'admin',
  }
}

function setLocalDevUser(c: AppContext) {
  c.set('userId', 1)
  c.set('userEmail', 'local@stockvision.dev')
  c.set('userRole', 'admin')
  c.set('userName', 'Local Dev')
}

// ─── JWT (using Web Crypto API, no external deps) ────────────────────────────
function base64url(data: ArrayBuffer | Uint8Array): string {
  return btoa(String.fromCharCode(...new Uint8Array(data)))
    .replace(/\+/g, '-').replace(/\//g, '_').replace(/=/g, '')
}

function b64urlDecode(s: string): Uint8Array<ArrayBuffer> {
  const b64 = s.replace(/-/g, '+').replace(/_/g, '/').padEnd(s.length + (4 - s.length % 4) % 4, '=')
  const raw = atob(b64)
  const bytes = new Uint8Array(new ArrayBuffer(raw.length))
  for (let i = 0; i < raw.length; i += 1) bytes[i] = raw.charCodeAt(i)
  return bytes
}

async function getHmacKey(secret: string) {
  return crypto.subtle.importKey(
    'raw', new TextEncoder().encode(secret),
    { name: 'HMAC', hash: 'SHA-256' }, false, ['sign', 'verify']
  )
}

export async function signJWT(payload: Record<string, unknown>, secret: string): Promise<string> {
  const jti    = crypto.randomUUID()   // 唯一 token ID，用於撤銷（blacklist）
  const header = base64url(new TextEncoder().encode(JSON.stringify({ alg: 'HS256', typ: 'JWT' })))
  const body   = base64url(new TextEncoder().encode(JSON.stringify({ ...payload, jti, iat: Math.floor(Date.now()/1000) })))
  const key    = await getHmacKey(secret)
  const sig    = await crypto.subtle.sign('HMAC', key, new TextEncoder().encode(`${header}.${body}`))
  return `${header}.${body}.${base64url(sig)}`
}

export async function verifyJWT(token: string, secret: string): Promise<Record<string, unknown> | null> {
  try {
    const [header, body, sig] = token.split('.')
    if (!header || !body || !sig) return null
    // [SECURITY] Defense-in-depth: 明確驗證 header alg 欄位，防止 algorithm confusion attack
    const decodedHeader = JSON.parse(new TextDecoder().decode(b64urlDecode(header)))
    if (decodedHeader.alg !== 'HS256') return null
    const key   = await getHmacKey(secret)
    const valid = await crypto.subtle.verify('HMAC', key, b64urlDecode(sig), new TextEncoder().encode(`${header}.${body}`))
    if (!valid) return null
    const payload = JSON.parse(new TextDecoder().decode(b64urlDecode(body)))
    if (payload.exp && payload.exp < Math.floor(Date.now()/1000)) return null
    return payload
  } catch { return null }
}

export type ActiveJwtResult =
  | { ok: true; payload: Record<string, unknown> }
  | { ok: false; reason: 'invalid' | 'revoked' }

/** 簽章＋alg＋exp（verifyJWT）之後再查 jwt_blacklist:<jti>。只有 JWT 路徑呼叫它；service token 必須在呼叫前就判斷完。 */
export async function verifyActiveJWT(
  token: string,
  env: { JWT_SECRET: string; KV: KVNamespace },
): Promise<ActiveJwtResult> {
  const payload = await verifyJWT(token, env.JWT_SECRET)
  if (!payload) return { ok: false, reason: 'invalid' }
  const jti = payload.jti as string | undefined
  if (jti) {
    const revoked = await env.KV.get(`jwt_blacklist:${jti}`)
    if (revoked !== null) return { ok: false, reason: 'revoked' }
  }
  return { ok: true, payload }
}

/** The primary admin is the admin whose email matches the ADMIN_EMAIL secret; the frontend reads this flag instead of shipping the address. */
export function isPrimaryAdmin(user: { email?: unknown; role?: unknown } | null | undefined, adminEmail?: string | null): boolean {
  const expected = adminEmail?.trim().toLowerCase()
  if (!expected || !user || user.role !== 'admin') return false
  return String(user.email ?? '').trim().toLowerCase() === expected
}

export function getBearerToken(authHeader?: string | null): string | null {
  if (!authHeader) return null
  const raw = authHeader.startsWith('Bearer ') ? authHeader.slice(7) : authHeader
  const token = raw.trim()
  return token.length > 0 ? token : null
}

export function hasServiceToken(
  token: string | null | undefined,
  serviceToken?: string,
  previousServiceToken?: string,
): boolean {
  return Boolean(
    token && ((serviceToken && token === serviceToken) || (previousServiceToken && token === previousServiceToken)),
  )
}

async function getJwtOrServicePayload(c: AppContext): Promise<Record<string, unknown> | null> {
  const token = getBearerToken(c.req.header('Authorization'))
  if (!token) return isLocalAuthBypass(c) ? localDevPayload() : null
  if (hasServiceToken(token, c.env.STOCKVISION_AUTH_TOKEN, c.env.STOCKVISION_AUTH_TOKEN_PREVIOUS)) {
    return { role: 'service', sub: 'service' }
  }
  const verified = await verifyActiveJWT(token, c.env)
  return verified.ok ? verified.payload : null
}

export async function requireServiceToken(c: AppContext): Promise<Response | null> {
  if (isLocalAuthBypass(c)) return null
  const token = getBearerToken(c.req.header('Authorization'))
  if (hasServiceToken(token, c.env.STOCKVISION_AUTH_TOKEN, c.env.STOCKVISION_AUTH_TOKEN_PREVIOUS)) return null
  return c.json({ error: 'Unauthorized' }, 401)
}

export async function requireValidToken(c: AppContext): Promise<Response | null> {
  const payload = await getJwtOrServicePayload(c)
  if (!payload) return c.json({ error: 'Unauthorized' }, 401)
  return null
}

export async function requireAdminJWT(c: AppContext): Promise<Response | null> {
  if (isLocalAuthBypass(c)) return null
  const token = getBearerToken(c.req.header('Authorization'))
  if (!token) return c.json({ error: 'Unauthorized' }, 401)
  const verified = await verifyActiveJWT(token, c.env)
  if (!verified.ok) return c.json({ error: 'Unauthorized' }, 401)
  if (verified.payload.role !== 'admin') return c.json({ error: 'Admin only' }, 403)
  return null
}

export async function requireAdminOrServiceToken(c: AppContext): Promise<Response | null> {
  const payload = await getJwtOrServicePayload(c)
  if (!payload) return c.json({ error: 'Unauthorized' }, 401)
  if (payload.role === 'service' || payload.role === 'admin') return null
  return c.json({ error: 'Admin only' }, 403)
}

export async function requirePaperOwner(c: AppContext): Promise<Response | null> {
  const authHeader = c.req.header('Authorization') ?? ''
  const token = authHeader.startsWith('Bearer ') ? authHeader.slice(7) : ''

  if (!token) return c.json({ error: 'Unauthorized' }, 401)

  // Option 1: AI Team / cron internal token (current token only; PREVIOUS is not accepted).
  const serviceToken = (c.env as any).STOCKVISION_AUTH_TOKEN as string | undefined
  if (serviceToken && token === serviceToken) return null

  // Option 2: active JWT session owned by the configured admin email.
  const verified = await verifyActiveJWT(token, c.env)
  if (verified.ok) {
    // Paper Trading / Auto Trade owner check.
    const ownerEmail = (c.env as any).ADMIN_EMAIL as string | undefined
    if (ownerEmail && verified.payload.email !== ownerEmail) {
      return c.json({ error: 'Paper Trading 僅限管理員帳號' }, 403)
    }
    return null
  }

  return c.json({ error: 'Unauthorized' }, 401)
}

// ─── Auth Middleware ─────────────────────────────────────────────────────────
export const authMiddleware = async (c: Context<{ Bindings: Bindings; Variables: Variables }>, next: Next) => {
  const authHeader = c.req.header('Authorization')
  const token = authHeader?.startsWith('Bearer ') ? authHeader.slice(7) : null

  if (!token && isLocalAuthBypass(c)) {
    setLocalDevUser(c)
    if (new URL(c.req.url).pathname.endsWith('/auth/me')) {
      return c.json({
        id: 1,
        email: 'local@stockvision.dev',
        name: 'Local Dev',
        avatar: null,
        role: 'admin',
        is_primary_admin: true,
        approval_status: 'approved',
        created_at: new Date().toISOString(),
      })
    }
    await next()
    return
  }
  if (!token) return c.json({ error: '請先登入' }, 401)

  const verified = await verifyActiveJWT(token, c.env)
  if (!verified.ok) {
    return c.json(
      { error: 'reason' in verified && verified.reason === 'revoked' ? 'Token 已撤銷，請重新登入' : 'Token 無效或已過期' },
      401,
    )
  }
  const { payload } = verified

  // [CODE-REVIEW-FIX] 2026-03-23: parseInt 替代 as number 強制 cast，sub 可能是 string
  c.set('userId',    parseInt(String(payload.sub), 10) as number)
  c.set('userEmail', payload.email as string)
  c.set('userRole',  payload.role as string)
  c.set('userName',  payload.name as string)
  await next()
}

// ─── JWT 撤銷（登出時呼叫）──────────────────────────────────────────────────
/** 將 token 加入 KV blacklist，TTL 設為 exp - now（token 自然過期後自動清除）*/
export async function revokeJWT(
  payload: Record<string, unknown>,
  kv: KVNamespace,
): Promise<void> {
  const jti = payload.jti as string | undefined
  if (!jti) return
  const exp = payload.exp as number | undefined
  const ttl = exp ? Math.max(60, exp - Math.floor(Date.now() / 1000)) : 60 * 60 * 24 * 7
  await kv.put(`jwt_blacklist:${jti}`, '1', { expirationTtl: ttl })
}

export const adminMiddleware = async (c: Context<{ Bindings: Bindings; Variables: Variables }>, next: Next) => {
  if (isLocalAuthBypass(c) && c.get('userRole') !== 'admin') {
    setLocalDevUser(c)
  }
  if (c.get('userRole') !== 'admin') return c.json({ error: '需要管理員權限' }, 403)
  await next()
}
