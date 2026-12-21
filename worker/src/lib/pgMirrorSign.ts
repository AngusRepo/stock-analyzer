/**
 * Cloud SQL Stage 1 (S1-4, board#788 / #581):
 * Shared HMAC signing, outbox payload_mac, and KV lost-marker key helpers
 * for Worker recorder (S1-2) and Worker trigger tasks (S1-4).
 *
 * Cross-language byte-exact contract with ml-controller/pg_mirror (Python):
 * - HTTP request signature (SPEC §3.4, SECURITY_REVIEW S-A):
 *     Header `X-PG-Mirror-Sig: v1=<lower-hex>`
 *     Header `X-PG-Mirror-Ts: <unix-seconds-int>`
 *     Header `X-PG-Mirror-Flush-Id: <flush_id>`
 *     Canonical message (UTF-8):
 *       "v1\n" + String(ts) + "\n" + flushId + "\n" + sha256Hex(rawBodyBytes)
 *     MAC: HMAC-SHA256(utf8(PG_MIRROR_HMAC_KEY), utf8(canonicalMessage))
 *     Time window: ±300 seconds; supports current + next key rotation.
 *
 * - Outbox payload_mac (SPEC §3.6, SECURITY_REVIEW §10-7):
 *     Format: `v1=<lower-hex>`
 *     Canonical message (UTF-8):
 *       "v1\n" + flushId + "\n" + parts.join("")
 *     MAC: HMAC-SHA256(utf8(PG_MIRROR_HMAC_KEY), utf8(canonicalMessage))
 *
 * - KV fallback lost marker (SPEC §3.2-6, §3.6):
 *     Key: `pg_mirror:lost:<yyyymmdd>:<uuid>`
 *     Value: JSON array of learning table names only (no payload/params)
 *     TTL: 35 days (3,024,000 seconds)
 */

export const PG_MIRROR_SIG_HEADER = 'X-PG-Mirror-Sig'
export const PG_MIRROR_TS_HEADER = 'X-PG-Mirror-Ts'
export const PG_MIRROR_FLUSH_ID_HEADER = 'X-PG-Mirror-Flush-Id'
export const PG_MIRROR_SIG_VERSION = 'v1'
export const PG_MIRROR_SIG_WINDOW_SECONDS = 300

export const PG_MIRROR_LOST_KEY_PREFIX = 'pg_mirror:lost:'
export const PG_MIRROR_LOST_TTL_SECONDS = 35 * 86_400
const PG_MIRROR_LOST_KEY_RE = /^pg_mirror:lost:(\d{8}):([A-Za-z0-9_-]{8,64})$/
const VALID_IDENTIFIER_RE = /^[A-Za-z_][A-Za-z0-9_]*$/
const MAX_FLUSH_ID_LENGTH = 256
const HEX_64_RE = /^[0-9a-f]{64}$/

const encoder = new TextEncoder()

function toBytes(input: string | Uint8Array): Uint8Array<ArrayBuffer> {
  if (typeof input === 'string') return encoder.encode(input)
  const copy = new Uint8Array(input.byteLength)
  copy.set(input)
  return copy
}

function bytesToHex(bytes: Uint8Array): string {
  let out = ''
  for (let i = 0; i < bytes.length; i += 1) {
    out += bytes[i].toString(16).padStart(2, '0')
  }
  return out
}

function isValidFlushId(flushId: string): boolean {
  if (typeof flushId !== 'string' || flushId.length === 0 || flushId.length > MAX_FLUSH_ID_LENGTH) {
    return false
  }
  return !/[\r\n\0]/.test(flushId)
}

function assertValidFlushId(flushId: string): void {
  if (!isValidFlushId(flushId)) {
    throw new Error('pg_mirror_invalid_flush_id')
  }
}

function normalizeKey(key: string): string {
  if (typeof key !== 'string' || key.trim().length === 0) {
    throw new Error('pg_mirror_hmac_key_missing')
  }
  return key.trim()
}

export async function sha256Hex(data: string | Uint8Array): Promise<string> {
  const bytes = toBytes(data)
  const digest = await crypto.subtle.digest('SHA-256', bytes)
  return bytesToHex(new Uint8Array(digest))
}

export async function hmacSha256Hex(key: string, message: string | Uint8Array): Promise<string> {
  const trimmedKey = normalizeKey(key)
  const cryptoKey = await crypto.subtle.importKey(
    'raw',
    encoder.encode(trimmedKey),
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    ['sign'],
  )
  const sig = await crypto.subtle.sign('HMAC', cryptoKey, toBytes(message))
  return bytesToHex(new Uint8Array(sig))
}

/** Constant-time ASCII string comparison for fixed-length hex digests. */
export function timingSafeEqualAscii(a: string, b: string): boolean {
  const maxLen = Math.max(a.length, b.length)
  let diff = a.length ^ b.length
  for (let i = 0; i < maxLen; i += 1) {
    const ca = i < a.length ? a.charCodeAt(i) : 0
    const cb = i < b.length ? b.charCodeAt(i) : 0
    diff |= ca ^ cb
  }
  return diff === 0
}

export function buildPgMirrorCanonicalRequestMessage(
  ts: number | string,
  flushId: string,
  bodySha256: string,
): string {
  const tsStr = String(ts).trim()
  if (!/^\d{1,16}$/.test(tsStr)) {
    throw new Error('pg_mirror_invalid_ts')
  }
  assertValidFlushId(flushId)
  if (!HEX_64_RE.test(bodySha256)) {
    throw new Error('pg_mirror_invalid_body_sha256')
  }
  return `${PG_MIRROR_SIG_VERSION}\n${tsStr}\n${flushId}\n${bodySha256}`
}

export interface PgMirrorSignedRequest {
  signatureHex: string
  headerValue: string
  ts: string
  flushId: string
  bodySha256: string
}

export async function signPgMirrorRequest(params: {
  key: string
  flushId: string
  body: string | Uint8Array
  ts?: number
}): Promise<PgMirrorSignedRequest> {
  const trimmedKey = normalizeKey(params.key)
  assertValidFlushId(params.flushId)
  const tsInt = Math.floor(params.ts ?? Date.now() / 1000)
  const ts = String(tsInt)
  const bodySha256 = await sha256Hex(params.body)
  const message = buildPgMirrorCanonicalRequestMessage(ts, params.flushId, bodySha256)
  const signatureHex = await hmacSha256Hex(trimmedKey, message)
  return {
    signatureHex,
    headerValue: `${PG_MIRROR_SIG_VERSION}=${signatureHex}`,
    ts,
    flushId: params.flushId,
    bodySha256,
  }
}

export async function buildPgMirrorRequestHeaders(params: {
  key: string
  flushId: string
  body: string | Uint8Array
  ts?: number
  extraHeaders?: Record<string, string>
}): Promise<Record<string, string>> {
  const signed = await signPgMirrorRequest(params)
  return {
    'Content-Type': 'application/json',
    ...(params.extraHeaders ?? {}),
    [PG_MIRROR_SIG_HEADER]: signed.headerValue,
    [PG_MIRROR_TS_HEADER]: signed.ts,
    [PG_MIRROR_FLUSH_ID_HEADER]: signed.flushId,
  }
}

export interface PgMirrorVerifyResult {
  ok: boolean
  reason?: string
}

export async function verifyPgMirrorRequest(params: {
  keys: readonly (string | undefined | null)[]
  headerValue: string | null | undefined
  ts: string | number | null | undefined
  flushId: string | null | undefined
  body: string | Uint8Array
  nowSeconds?: number
  windowSeconds?: number
}): Promise<PgMirrorVerifyResult> {
  const validKeys = params.keys
    .filter((k): k is string => typeof k === 'string' && k.trim().length > 0)
    .map((k) => k.trim())
  if (validKeys.length === 0) {
    return { ok: false, reason: 'hmac_key_not_configured' }
  }
  const rawHeader = (params.headerValue ?? '').trim()
  const prefix = `${PG_MIRROR_SIG_VERSION}=`
  if (!rawHeader.startsWith(prefix)) {
    return { ok: false, reason: 'invalid_sig_format' }
  }
  const providedHex = rawHeader.slice(prefix.length)
  if (!HEX_64_RE.test(providedHex)) {
    return { ok: false, reason: 'invalid_sig_hex' }
  }
  const tsStr = String(params.ts ?? '').trim()
  if (!/^\d{1,16}$/.test(tsStr)) {
    return { ok: false, reason: 'invalid_ts' }
  }
  const tsNum = Number.parseInt(tsStr, 10)
  const nowSec = Math.floor(params.nowSeconds ?? Date.now() / 1000)
  const windowSec = params.windowSeconds ?? PG_MIRROR_SIG_WINDOW_SECONDS
  if (Math.abs(nowSec - tsNum) > windowSec) {
    return { ok: false, reason: 'ts_out_of_window' }
  }
  const flushId = (params.flushId ?? '').trim()
  if (!isValidFlushId(flushId)) {
    return { ok: false, reason: 'invalid_flush_id' }
  }
  const bodySha256 = await sha256Hex(params.body)
  const message = buildPgMirrorCanonicalRequestMessage(tsStr, flushId, bodySha256)
  for (const key of validKeys) {
    const expectedHex = await hmacSha256Hex(key, message)
    if (timingSafeEqualAscii(providedHex, expectedHex)) {
      return { ok: true }
    }
  }
  return { ok: false, reason: 'sig_mismatch' }
}

/**
 * Compute outbox `payload_mac` (SPEC §3.6, SECURITY_REVIEW §10-7):
 *   "v1=" + HMAC-SHA256(key, "v1\n" + flushId + "\n" + parts.join(""))
 */
export async function computePgMirrorPayloadMac(
  key: string,
  flushId: string,
  parts: readonly string[],
): Promise<string> {
  const trimmedKey = normalizeKey(key)
  assertValidFlushId(flushId)
  const canonical = `${PG_MIRROR_SIG_VERSION}\n${flushId}\n${parts.join('')}`
  const hex = await hmacSha256Hex(trimmedKey, canonical)
  return `${PG_MIRROR_SIG_VERSION}=${hex}`
}

export async function verifyPgMirrorPayloadMac(params: {
  keys: readonly (string | undefined | null)[]
  flushId: string
  parts: readonly string[]
  payloadMac: string | null | undefined
}): Promise<PgMirrorVerifyResult> {
  const validKeys = params.keys
    .filter((k): k is string => typeof k === 'string' && k.trim().length > 0)
    .map((k) => k.trim())
  if (validKeys.length === 0) {
    return { ok: false, reason: 'hmac_key_not_configured' }
  }
  if (!isValidFlushId(params.flushId)) {
    return { ok: false, reason: 'invalid_flush_id' }
  }
  const rawMac = (params.payloadMac ?? '').trim()
  const prefix = `${PG_MIRROR_SIG_VERSION}=`
  if (!rawMac.startsWith(prefix)) {
    return { ok: false, reason: 'invalid_mac_format' }
  }
  const providedHex = rawMac.slice(prefix.length)
  if (!HEX_64_RE.test(providedHex)) {
    return { ok: false, reason: 'invalid_mac_hex' }
  }
  const canonical = `${PG_MIRROR_SIG_VERSION}\n${params.flushId}\n${params.parts.join('')}`
  for (const key of validKeys) {
    const expectedHex = await hmacSha256Hex(key, canonical)
    if (timingSafeEqualAscii(providedHex, expectedHex)) {
      return { ok: true }
    }
  }
  return { ok: false, reason: 'mac_mismatch' }
}

export function buildPgMirrorLostKvKey(
  dateYyyymmdd: string,
  uuid = crypto.randomUUID().replaceAll('-', ''),
): string {
  if (!/^\d{8}$/.test(dateYyyymmdd)) {
    throw new Error('pg_mirror_invalid_lost_date')
  }
  if (!/^[A-Za-z0-9_-]{8,64}$/.test(uuid)) {
    throw new Error('pg_mirror_invalid_lost_uuid')
  }
  return `${PG_MIRROR_LOST_KEY_PREFIX}${dateYyyymmdd}:${uuid}`
}

export function parsePgMirrorLostKvKey(
  key: string,
): { dateYyyymmdd: string; uuid: string } | null {
  const match = PG_MIRROR_LOST_KEY_RE.exec(key)
  if (!match) return null
  return { dateYyyymmdd: match[1], uuid: match[2] }
}

export function sanitizePgMirrorTableNames(tables: readonly unknown[]): string[] {
  const seen = new Set<string>()
  for (const item of tables) {
    if (typeof item !== 'string') continue
    const trimmed = item.trim()
    if (VALID_IDENTIFIER_RE.test(trimmed)) {
      seen.add(trimmed)
    }
  }
  return [...seen].sort()
}

export function serializePgMirrorLostValue(tables: readonly string[]): string {
  return JSON.stringify(sanitizePgMirrorTableNames(tables))
}

export function parsePgMirrorLostValue(raw: string | null | undefined): string[] {
  if (!raw) return []
  try {
    const parsed = JSON.parse(raw) as unknown
    if (Array.isArray(parsed)) {
      return sanitizePgMirrorTableNames(parsed)
    }
    if (parsed && typeof parsed === 'object' && Array.isArray((parsed as { tables?: unknown }).tables)) {
      return sanitizePgMirrorTableNames((parsed as { tables: unknown[] }).tables)
    }
    return []
  } catch {
    return []
  }
}
