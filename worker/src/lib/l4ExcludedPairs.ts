/**
 * Compact upper-triangle bitset encoding/decoding for L4 excluded_pairs (Card #927).
 *
 * Format (`pair-bitset-v1`):
 *   {
 *     schema: 'pair-bitset-v1',
 *     symbols: string[],   // strictly ascending codepoint order; exact set of targets
 *     pair_count: number,  // exact popcount of set bits in `bits`
 *     bits: string,        // canonical standard RFC 4648 base64 of ceil(N*(N-1)/2 / 8) bytes
 *   }
 *
 * Bit indexing for 0 <= i < j < N (row-major upper triangle, LSB-first within each byte):
 *   k = i * N - (i * (i + 1)) / 2 + (j - i - 1)
 *   byteIdx = k >> 3
 *   bitMask = 1 << (k & 7)
 * Trailing unused bits in the final byte (bit index >= N*(N-1)/2) MUST be 0.
 */

export const PAIR_BITSET_SCHEMA = 'pair-bitset-v1' as const

export interface ExcludedPairsV2 {
  schema: typeof PAIR_BITSET_SCHEMA
  symbols: string[]
  pair_count: number
  bits: string
}

const CANONICAL_BASE64_RE = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/
const BASE64_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/'
const BASE64_DECODE = new Int16Array(128).fill(-1)
for (let i = 0; i < BASE64_ALPHABET.length; i++) {
  BASE64_DECODE[BASE64_ALPHABET.charCodeAt(i)] = i
}

const POPCOUNT_LUT = new Uint8Array(256)
for (let i = 0; i < 256; i++) {
  POPCOUNT_LUT[i] = POPCOUNT_LUT[i >> 1] + (i & 1)
}

const CTZ_LUT = new Uint8Array(256)
for (let i = 1; i < 256; i++) {
  let c = 0
  let v = i
  while ((v & 1) === 0) {
    v >>= 1
    c++
  }
  CTZ_LUT[i] = c
}

function compareCodepoint(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0
}

function pairBitIndex(n: number, i: number, j: number): number {
  return i * n - ((i * (i + 1)) / 2) + (j - i - 1)
}

function encodeBase64(bytes: Uint8Array): string {
  if (bytes.length === 0) return ''
  const chunks: string[] = []
  let out = ''
  for (let i = 0; i < bytes.length; i += 3) {
    const b0 = bytes[i]
    const has1 = i + 1 < bytes.length
    const has2 = i + 2 < bytes.length
    const b1 = has1 ? bytes[i + 1] : 0
    const b2 = has2 ? bytes[i + 2] : 0
    const triple = (b0 << 16) | (b1 << 8) | b2
    out += BASE64_ALPHABET[(triple >> 18) & 63]
      + BASE64_ALPHABET[(triple >> 12) & 63]
      + (has1 ? BASE64_ALPHABET[(triple >> 6) & 63] : '=')
      + (has2 ? BASE64_ALPHABET[triple & 63] : '=')
    if (out.length >= 16384) {
      chunks.push(out)
      out = ''
    }
  }
  if (out) chunks.push(out)
  return chunks.join('')
}

function decodeCanonicalBase64(bits: string, expectedBytes: number): Uint8Array {
  if (expectedBytes === 0) {
    if (bits !== '') throw new Error('l4_excluded_pair_invalid')
    return new Uint8Array(0)
  }
  if (!bits || !CANONICAL_BASE64_RE.test(bits)) {
    throw new Error('l4_excluded_pair_invalid')
  }
  const pad = bits.endsWith('==') ? 2 : bits.endsWith('=') ? 1 : 0
  const decodedLen = (bits.length / 4) * 3 - pad
  if (decodedLen !== expectedBytes) {
    throw new Error('l4_excluded_pair_invalid')
  }
  const out = new Uint8Array(decodedLen)
  let outPos = 0
  for (let i = 0; i < bits.length; i += 4) {
    const c0 = BASE64_DECODE[bits.charCodeAt(i)]
    const c1 = BASE64_DECODE[bits.charCodeAt(i + 1)]
    const isLast = i + 4 === bits.length
    const c2 = isLast && pad === 2 ? 0 : BASE64_DECODE[bits.charCodeAt(i + 2)]
    const c3 = isLast && pad >= 1 ? 0 : BASE64_DECODE[bits.charCodeAt(i + 3)]
    if (c0 < 0 || c1 < 0 || c2 < 0 || c3 < 0) {
      throw new Error('l4_excluded_pair_invalid')
    }
    // Enforce canonical zero padding bits in base64 tail.
    if (isLast && pad === 2 && (c1 & 0x0f) !== 0) {
      throw new Error('l4_excluded_pair_invalid')
    }
    if (isLast && pad === 1 && (c2 & 0x03) !== 0) {
      throw new Error('l4_excluded_pair_invalid')
    }
    const triple = (c0 << 18) | (c1 << 12) | (c2 << 6) | c3
    out[outPos++] = (triple >> 16) & 0xff
    if (outPos < decodedLen) out[outPos++] = (triple >> 8) & 0xff
    if (outPos < decodedLen) out[outPos++] = triple & 0xff
  }
  return out
}

function validateSortedSymbols(raw: unknown, targetSymbols?: readonly string[]): string[] {
  if (!Array.isArray(raw)) throw new Error('l4_excluded_pair_invalid')
  for (let i = 0; i < raw.length; i++) {
    const sym = raw[i]
    if (typeof sym !== 'string' || !sym) throw new Error('l4_excluded_pair_invalid')
    if (i > 0 && !(raw[i - 1] < sym)) throw new Error('l4_excluded_pair_invalid')
  }
  const symbols = raw as string[]
  if (targetSymbols !== undefined) {
    const expected = [...targetSymbols].sort(compareCodepoint)
    if (expected.length !== symbols.length) throw new Error('l4_excluded_pair_invalid')
    for (let i = 0; i < expected.length; i++) {
      if (i > 0 && expected[i - 1] === expected[i]) throw new Error('l4_excluded_pair_invalid')
      if (symbols[i] !== expected[i]) throw new Error('l4_excluded_pair_invalid')
    }
  }
  return symbols
}

export function encodeExcludedPairsV2(
  symbols: readonly string[],
  excludedPairs: ReadonlyArray<readonly string[]>,
): ExcludedPairsV2 {
  for (const s of symbols) {
    if (typeof s !== 'string' || !s) throw new Error('l4_excluded_pair_invalid')
  }
  const sortedSyms = [...symbols].sort(compareCodepoint)
  const symIdx = new Map<string, number>()
  for (let i = 0; i < sortedSyms.length; i++) {
    if (i > 0 && sortedSyms[i - 1] === sortedSyms[i]) throw new Error('l4_excluded_pair_invalid')
    symIdx.set(sortedSyms[i], i)
  }
  const n = sortedSyms.length
  const totalBits = (n * (n - 1)) / 2
  const buf = new Uint8Array(Math.ceil(totalBits / 8))
  let pairCount = 0
  for (const pair of excludedPairs) {
    if (!Array.isArray(pair) || pair.length !== 2 || typeof pair[0] !== 'string' || typeof pair[1] !== 'string' || pair[0] === pair[1]) {
      throw new Error('l4_excluded_pair_invalid')
    }
    const a = symIdx.get(pair[0])
    const b = symIdx.get(pair[1])
    if (a === undefined || b === undefined) throw new Error('l4_excluded_pair_invalid')
    const i = a < b ? a : b
    const j = a < b ? b : a
    const bit = pairBitIndex(n, i, j)
    const byteIdx = bit >>> 3
    const mask = 1 << (bit & 7)
    if ((buf[byteIdx] & mask) === 0) {
      buf[byteIdx] |= mask
      pairCount++
    }
  }
  return {
    schema: PAIR_BITSET_SCHEMA,
    symbols: sortedSyms,
    pair_count: pairCount,
    bits: encodeBase64(buf),
  }
}

export function decodeExcludedPairsV2(v2: unknown, targetSymbols?: readonly string[]): Array<[string, string]> {
  if (!v2 || typeof v2 !== 'object' || Array.isArray(v2)) {
    throw new Error('l4_excluded_pair_invalid')
  }
  const obj = v2 as Record<string, unknown>
  const keys = Object.keys(obj)
  if (keys.length !== 4
    || !Object.hasOwn(obj, 'schema')
    || !Object.hasOwn(obj, 'symbols')
    || !Object.hasOwn(obj, 'pair_count')
    || !Object.hasOwn(obj, 'bits')) {
    throw new Error('l4_excluded_pair_invalid')
  }
  if (obj.schema !== PAIR_BITSET_SCHEMA) {
    throw new Error('l4_excluded_pair_invalid')
  }
  const symbols = validateSortedSymbols(obj.symbols, targetSymbols)
  const pairCount = obj.pair_count
  const bits = obj.bits
  if (typeof pairCount !== 'number' || !Number.isSafeInteger(pairCount) || pairCount < 0 || typeof bits !== 'string') {
    throw new Error('l4_excluded_pair_invalid')
  }
  const n = symbols.length
  const totalBits = (n * (n - 1)) / 2
  const expectedBytes = Math.ceil(totalBits / 8)
  if (pairCount > totalBits) {
    throw new Error('l4_excluded_pair_invalid')
  }
  const raw = decodeCanonicalBase64(bits, expectedBytes)
  if (expectedBytes === 0) {
    if (pairCount !== 0) throw new Error('l4_excluded_pair_invalid')
    return []
  }
  const rem = totalBits & 7
  if (rem !== 0 && (raw[expectedBytes - 1] >>> rem) !== 0) {
    throw new Error('l4_excluded_pair_invalid')
  }
  let popcount = 0
  for (let i = 0; i < raw.length; i++) {
    popcount += POPCOUNT_LUT[raw[i]]
  }
  if (popcount !== pairCount) {
    throw new Error('l4_excluded_pair_invalid')
  }
  const pairs: Array<[string, string]> = []
  if (pairCount === 0) return pairs

  let bitOffset = 0
  for (let i = 0; i < n - 1; i++) {
    const rowLen = n - 1 - i
    const rowEnd = bitOffset + rowLen
    const symI = symbols[i]
    let byteIdx = bitOffset >>> 3
    const endByte = (rowEnd - 1) >>> 3
    while (byteIdx <= endByte) {
      let b = raw[byteIdx]
      if (b !== 0) {
        const baseBit = byteIdx << 3
        if (baseBit < bitOffset) {
          b &= ~((1 << (bitOffset - baseBit)) - 1) & 0xff
        }
        if (baseBit + 8 > rowEnd) {
          b &= (1 << (rowEnd - baseBit)) - 1
        }
        while (b !== 0) {
          const tz = CTZ_LUT[b]
          const k = baseBit + tz
          const j = i + 1 + (k - bitOffset)
          pairs.push([symI, symbols[j]])
          b &= b - 1
        }
      }
      byteIdx++
    }
    bitOffset = rowEnd
  }
  return pairs
}

/**
 * Single shared TypeScript decoder for both legacy `excluded_pairs` and `excluded_pairs_v2`.
 * Rejects plans where both fields exist, unknown `excluded_pairs_v*` keys exist,
 * or either format violates schema / symbol-set / popcount invariants.
 */
export function decodeExcludedPairs(constraints: unknown, targetSymbols: readonly string[]): Array<[string, string]> {
  if (!constraints || typeof constraints !== 'object' || Array.isArray(constraints)) {
    throw new Error('l4_excluded_pair_invalid')
  }
  const c = constraints as Record<string, unknown>
  for (const key of Object.keys(c)) {
    if (key.startsWith('excluded_pairs_') && key !== 'excluded_pairs_v2' && c[key] !== undefined) {
      throw new Error('l4_excluded_pair_invalid')
    }
  }
  const hasV1 = Object.hasOwn(c, 'excluded_pairs') && c.excluded_pairs !== undefined
  const hasV2 = Object.hasOwn(c, 'excluded_pairs_v2') && c.excluded_pairs_v2 !== undefined
  if (hasV1 && hasV2) {
    throw new Error('l4_excluded_pair_invalid')
  }
  if (hasV2) {
    return decodeExcludedPairsV2(c.excluded_pairs_v2, targetSymbols)
  }
  if (hasV1) {
    const rawPairs = c.excluded_pairs
    if (!Array.isArray(rawPairs)) throw new Error('l4_excluded_pair_invalid')
    const targetSet = new Set(targetSymbols)
    const pairs: Array<[string, string]> = []
    for (const pair of rawPairs) {
      if (!Array.isArray(pair) || pair.length !== 2
        || typeof pair[0] !== 'string' || typeof pair[1] !== 'string'
        || pair[0] === pair[1] || !targetSet.has(pair[0]) || !targetSet.has(pair[1])) {
        throw new Error('l4_excluded_pair_invalid')
      }
      pairs.push([pair[0], pair[1]])
    }
    return pairs
  }
  return []
}
