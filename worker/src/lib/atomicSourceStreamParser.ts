/**
 * Memory-bounded streaming JSON extractor for `atomic-strategy-source-v1` payloads
 * (Board #232 2026-12-24 Worker memory fix).
 *
 * Extracts only the fields needed by full-day neutral-sentiment relabeling:
 *   - Top-level identity: `schema_version`, `signal_date`, `producer_run_id`
 *   - `inputs.specs`, `inputs.options`, and `inputs.universe` (parsed one candidate
 *     object at a time and immediately pruned to the spec + code signal whitelist)
 *
 * Large unused subtrees (notably `post_overlay`, ~34 MB) are syntactically skipped
 * with zero string buffering while the caller still hashes every byte of every fragment.
 */
import type { AtomicShadowOptions } from './atomicStrategyShadow'
import { PLE_ROUTER_REQUIRED_SIGNAL_KEYS } from './multiStrategyPleRouter'
import type { StrategyCandidatePoolCandidate } from './strategyCandidatePool'
import {
  collectRequiredStrategySignalKeys,
  type StrategySignalKeyWhitelist,
  type StrategySpec,
} from './strategySpec'

export interface StreamedAtomicRelabelSource {
  schema_version: string
  signal_date: string
  producer_run_id: string
  inputs: {
    specs: StrategySpec[]
    options: AtomicShadowOptions
    universe: StrategyCandidatePoolCandidate[]
  }
}

export function buildRelabelSignalWhitelist(specs: readonly StrategySpec[]): StrategySignalKeyWhitelist {
  return collectRequiredStrategySignalKeys(specs, PLE_ROUTER_REQUIRED_SIGNAL_KEYS)
}

function parseSignalMapForPruning(value: unknown): Record<string, unknown> | null {
  if (!value) return null
  if (typeof value === 'object' && !Array.isArray(value)) return value as Record<string, unknown>
  if (typeof value !== 'string') return null
  const trimmed = value.trim()
  if (!trimmed) return null
  try {
    const parsed = JSON.parse(trimmed)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? parsed as Record<string, unknown>
      : null
  } catch {
    return null
  }
}

function pruneSignalRecord(
  map: unknown,
  allowedKeys: ReadonlySet<string>,
  keepAll: boolean,
): unknown {
  if (keepAll || map == null) return map
  const record = parseSignalMapForPruning(map)
  if (!record) return map
  const pruned: Record<string, unknown> = {}
  for (const [key, val] of Object.entries(record)) {
    if (val == null || val === '') continue
    const cleanKey = key.trim()
    if (cleanKey && allowedKeys.has(cleanKey)) {
      pruned[key] = val
    }
  }
  return pruned
}

export function pruneRawSignalsForRelabel(
  rawSignals: unknown,
  whitelist: StrategySignalKeyWhitelist,
): unknown {
  if (!rawSignals || typeof rawSignals !== 'object' || Array.isArray(rawSignals)) {
    return rawSignals
  }
  const src = rawSignals as Record<string, unknown>
  if (whitelist.keepAllFactorSignals && whitelist.keepAllTechnicalIndicators) {
    return src
  }
  const out: Record<string, unknown> = {}
  for (const [key, value] of Object.entries(src)) {
    if (key === 'factorSignals') {
      out.factorSignals = pruneSignalRecord(value, whitelist.factorSignals, whitelist.keepAllFactorSignals)
    } else if (key === 'technicalIndicators') {
      out.technicalIndicators = pruneSignalRecord(
        value,
        whitelist.technicalIndicators,
        whitelist.keepAllTechnicalIndicators,
      )
    } else {
      out[key] = value
    }
  }
  return out
}

export function pruneCandidateForRelabel<T extends StrategyCandidatePoolCandidate>(
  candidate: T,
  whitelist: StrategySignalKeyWhitelist,
): T {
  if (!candidate || typeof candidate !== 'object' || !candidate.raw_signals) return candidate
  return {
    ...candidate,
    raw_signals: pruneRawSignalsForRelabel(candidate.raw_signals, whitelist) as T['raw_signals'],
  }
}

type ParserMode =
  | 'before_root'
  | 'root_obj'
  | 'inputs_obj'
  | 'universe_arr'
  | 'capture_value'
  | 'skip_value'
  | 'after_root'

type ObjPhase = 'expect_key_or_end' | 'expect_key' | 'in_key' | 'expect_colon' | 'expect_value' | 'after_value'
type ArrPhase = 'expect_elem_or_end' | 'expect_elem' | 'after_elem'
type CaptureTarget = 'schema_version' | 'signal_date' | 'producer_run_id' | 'specs' | 'options' | 'universe_elem'
type ValueKind = 'unknown' | 'container' | 'string' | 'primitive'

function isWs(code: number): boolean {
  return code === 32 || code === 9 || code === 10 || code === 13
}

function isPrimitiveTerminator(code: number): boolean {
  return isWs(code) || code === 44 || code === 125 || code === 93 // , } ]
}

export class AtomicRelabelSourceStreamParser {
  private mode: ParserMode = 'before_root'
  private parentMode: 'root_obj' | 'inputs_obj' | 'universe_arr' = 'root_obj'
  private objPhase: ObjPhase = 'expect_key_or_end'
  private arrPhase: ArrPhase = 'expect_elem_or_end'
  private currentKeyParts: string[] = []
  private currentKey = ''

  // Active value capture / skip state
  private captureTarget: CaptureTarget = 'schema_version'
  private captureParts: string[] = []
  private valueKind: ValueKind = 'unknown'
  private valueDepth = 0
  private inString = false
  private escapeNext = false

  // Extracted outputs
  private schemaVersion: string | null = null
  private signalDate: string | null = null
  private producerRunId: string | null = null
  private specs: StrategySpec[] | null = null
  private options: AtomicShadowOptions | null = null
  private universe: StrategyCandidatePoolCandidate[] | null = null
  private whitelist: StrategySignalKeyWhitelist | null = null
  private unprunedUniversePending = false

  feed(chunk: string): void {
    const len = chunk.length
    let i = 0

    while (i < len) {
      if (this.mode === 'skip_value') {
        i = this.consumeSkipValue(chunk, i, len)
        continue
      }
      if (this.mode === 'capture_value') {
        i = this.consumeCaptureValue(chunk, i, len)
        continue
      }

      const code = chunk.charCodeAt(i)

      if (this.mode === 'before_root') {
        if (isWs(code)) {
          i += 1
          continue
        }
        if (code !== 123) { // {
          throw new Error('atomic_source_stream_expected_root_object')
        }
        this.mode = 'root_obj'
        this.objPhase = 'expect_key_or_end'
        i += 1
        continue
      }

      if (this.mode === 'after_root') {
        if (isWs(code)) {
          i += 1
          continue
        }
        throw new Error('atomic_source_stream_trailing_content')
      }

      if (this.mode === 'root_obj' || this.mode === 'inputs_obj') {
        i = this.consumeObject(chunk, i, len)
        continue
      }

      if (this.mode === 'universe_arr') {
        i = this.consumeUniverseArray(chunk, i, len)
        continue
      }
    }
  }

  finish(): StreamedAtomicRelabelSource {
    if (this.mode !== 'after_root') {
      throw new Error(`atomic_source_stream_truncated:${this.mode}`)
    }
    if (!this.specs || !this.options || !this.universe) {
      throw new Error('atomic_source_stream_inputs_incomplete')
    }
    if (this.unprunedUniversePending && this.whitelist) {
      for (let idx = 0; idx < this.universe.length; idx += 1) {
        this.universe[idx] = pruneCandidateForRelabel(this.universe[idx], this.whitelist)
      }
      this.unprunedUniversePending = false
    }
    return {
      schema_version: this.schemaVersion ?? '',
      signal_date: this.signalDate ?? '',
      producer_run_id: this.producerRunId ?? '',
      inputs: {
        specs: this.specs,
        options: this.options,
        universe: this.universe,
      },
    }
  }

  private consumeObject(chunk: string, i: number, len: number): number {
    while (i < len && (this.mode === 'root_obj' || this.mode === 'inputs_obj')) {
      const code = chunk.charCodeAt(i)
      if (this.objPhase === 'in_key') {
        const start = i
        while (i < len) {
          const c = chunk.charCodeAt(i)
          if (this.escapeNext) {
            this.escapeNext = false
            i += 1
            continue
          }
          if (c === 92) { // \
            this.escapeNext = true
            i += 1
            continue
          }
          if (c === 34) { // "
            this.currentKeyParts.push(chunk.slice(start, i + 1))
            this.currentKey = JSON.parse(this.currentKeyParts.join(''))
            this.currentKeyParts.length = 0
            this.inString = false
            this.objPhase = 'expect_colon'
            i += 1
            break
          }
          i += 1
        }
        if (this.objPhase === 'in_key') {
          this.currentKeyParts.push(chunk.slice(start, len))
        }
        continue
      }

      if (isWs(code)) {
        i += 1
        continue
      }

      if (this.objPhase === 'expect_key_or_end' || this.objPhase === 'expect_key') {
        if (code === 125 && this.objPhase === 'expect_key_or_end') { // }
          i += 1
          if (this.mode === 'inputs_obj') {
            this.mode = 'root_obj'
            this.objPhase = 'after_value'
          } else {
            this.mode = 'after_root'
          }
          return i
        }
        if (code !== 34) { // "
          throw new Error(`atomic_source_stream_expected_key:${this.mode}`)
        }
        this.currentKeyParts.length = 0
        this.currentKeyParts.push('"')
        this.inString = true
        this.escapeNext = false
        this.objPhase = 'in_key'
        i += 1
        continue
      }

      if (this.objPhase === 'expect_colon') {
        if (code !== 58) { // :
          throw new Error(`atomic_source_stream_expected_colon:${this.currentKey}`)
        }
        this.objPhase = 'expect_value'
        i += 1
        continue
      }

      if (this.objPhase === 'expect_value') {
        if (this.mode === 'root_obj') {
          if (this.currentKey === 'inputs' && code === 123) { // {
            this.mode = 'inputs_obj'
            this.objPhase = 'expect_key_or_end'
            i += 1
            return i
          }
          if (
            this.currentKey === 'schema_version'
            || this.currentKey === 'signal_date'
            || this.currentKey === 'producer_run_id'
          ) {
            this.startCapture('root_obj', this.currentKey)
            return i
          }
          this.startSkip('root_obj')
          return i
        } else {
          // inputs_obj
          if (this.currentKey === 'universe' && code === 91) { // [
            this.universe = []
            this.mode = 'universe_arr'
            this.arrPhase = 'expect_elem_or_end'
            i += 1
            return i
          }
          if (this.currentKey === 'specs' || this.currentKey === 'options') {
            this.startCapture('inputs_obj', this.currentKey)
            return i
          }
          this.startSkip('inputs_obj')
          return i
        }
      }

      if (this.objPhase === 'after_value') {
        if (code === 44) { // ,
          this.objPhase = 'expect_key'
          i += 1
          continue
        }
        if (code === 125) { // }
          i += 1
          if (this.mode === 'inputs_obj') {
            this.mode = 'root_obj'
            this.objPhase = 'after_value'
          } else {
            this.mode = 'after_root'
          }
          return i
        }
        throw new Error(`atomic_source_stream_expected_comma_or_end:${this.mode}`)
      }
    }
    return i
  }

  private consumeUniverseArray(chunk: string, i: number, len: number): number {
    while (i < len && this.mode === 'universe_arr') {
      const code = chunk.charCodeAt(i)
      if (isWs(code)) {
        i += 1
        continue
      }
      if (this.arrPhase === 'expect_elem_or_end' || this.arrPhase === 'expect_elem') {
        if (code === 93 && this.arrPhase === 'expect_elem_or_end') { // ]
          i += 1
          this.mode = 'inputs_obj'
          this.objPhase = 'after_value'
          return i
        }
        this.startCapture('universe_arr', 'universe_elem')
        return i
      }
      if (this.arrPhase === 'after_elem') {
        if (code === 44) { // ,
          this.arrPhase = 'expect_elem'
          i += 1
          continue
        }
        if (code === 93) { // ]
          i += 1
          this.mode = 'inputs_obj'
          this.objPhase = 'after_value'
          return i
        }
        throw new Error('atomic_source_stream_expected_array_comma_or_end')
      }
    }
    return i
  }

  private startCapture(parent: 'root_obj' | 'inputs_obj' | 'universe_arr', target: CaptureTarget): void {
    this.parentMode = parent
    this.captureTarget = target
    this.captureParts.length = 0
    this.valueKind = 'unknown'
    this.valueDepth = 0
    this.inString = false
    this.escapeNext = false
    this.mode = 'capture_value'
  }

  private startSkip(parent: 'root_obj' | 'inputs_obj' | 'universe_arr'): void {
    this.parentMode = parent
    this.valueKind = 'unknown'
    this.valueDepth = 0
    this.inString = false
    this.escapeNext = false
    this.mode = 'skip_value'
  }

  private finishValue(): void {
    this.mode = this.parentMode
    if (this.parentMode === 'universe_arr') {
      this.arrPhase = 'after_elem'
    } else {
      this.objPhase = 'after_value'
    }
  }

  private commitCapturedValue(): void {
    const rawText = this.captureParts.join('')
    this.captureParts.length = 0
    const parsed = JSON.parse(rawText)
    switch (this.captureTarget) {
      case 'schema_version':
        this.schemaVersion = typeof parsed === 'string' ? parsed : String(parsed ?? '')
        break
      case 'signal_date':
        this.signalDate = typeof parsed === 'string' ? parsed : String(parsed ?? '')
        break
      case 'producer_run_id':
        this.producerRunId = typeof parsed === 'string' ? parsed : String(parsed ?? '')
        break
      case 'specs':
        if (!Array.isArray(parsed)) throw new Error('atomic_source_stream_specs_not_array')
        this.specs = parsed as StrategySpec[]
        this.whitelist = buildRelabelSignalWhitelist(this.specs)
        if (this.unprunedUniversePending && this.universe) {
          for (let idx = 0; idx < this.universe.length; idx += 1) {
            this.universe[idx] = pruneCandidateForRelabel(this.universe[idx], this.whitelist)
          }
          this.unprunedUniversePending = false
        }
        break
      case 'options':
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
          throw new Error('atomic_source_stream_options_not_object')
        }
        this.options = parsed as AtomicShadowOptions
        break
      case 'universe_elem': {
        const candidate = parsed as StrategyCandidatePoolCandidate
        if (this.whitelist) {
          this.universe!.push(pruneCandidateForRelabel(candidate, this.whitelist))
        } else {
          this.universe!.push(candidate)
          this.unprunedUniversePending = true
        }
        break
      }
    }
    this.finishValue()
  }

  private consumeCaptureValue(chunk: string, i: number, len: number): number {
    if (this.valueKind === 'unknown') {
      while (i < len && isWs(chunk.charCodeAt(i))) i += 1
      if (i >= len) return i
      const c = chunk.charCodeAt(i)
      if (c === 123 || c === 91) { // { [
        this.valueKind = 'container'
        this.valueDepth = 1
        this.captureParts.push(chunk[i])
        i += 1
      } else if (c === 34) { // "
        this.valueKind = 'string'
        this.inString = true
        this.escapeNext = false
        this.captureParts.push('"')
        i += 1
      } else {
        this.valueKind = 'primitive'
      }
    }

    const start = i
    if (this.valueKind === 'string') {
      while (i < len) {
        const c = chunk.charCodeAt(i)
        if (this.escapeNext) {
          this.escapeNext = false
          i += 1
          continue
        }
        if (c === 92) {
          this.escapeNext = true
          i += 1
          continue
        }
        if (c === 34) {
          this.inString = false
          this.captureParts.push(chunk.slice(start, i + 1))
          this.commitCapturedValue()
          return i + 1
        }
        i += 1
      }
      if (start < len) this.captureParts.push(chunk.slice(start, len))
      return len
    }

    if (this.valueKind === 'primitive') {
      while (i < len) {
        if (isPrimitiveTerminator(chunk.charCodeAt(i))) {
          if (start < i) this.captureParts.push(chunk.slice(start, i))
          this.commitCapturedValue()
          return i
        }
        i += 1
      }
      if (start < len) this.captureParts.push(chunk.slice(start, len))
      return len
    }

    // container
    while (i < len) {
      const c = chunk.charCodeAt(i)
      if (this.inString) {
        if (this.escapeNext) {
          this.escapeNext = false
        } else if (c === 92) {
          this.escapeNext = true
        } else if (c === 34) {
          this.inString = false
        }
        i += 1
        continue
      }
      if (c === 34) {
        this.inString = true
      } else if (c === 123 || c === 91) {
        this.valueDepth += 1
      } else if (c === 125 || c === 93) {
        this.valueDepth -= 1
        if (this.valueDepth === 0) {
          this.captureParts.push(chunk.slice(start, i + 1))
          this.commitCapturedValue()
          return i + 1
        }
      }
      i += 1
    }
    if (start < len) this.captureParts.push(chunk.slice(start, len))
    return len
  }

  private consumeSkipValue(chunk: string, i: number, len: number): number {
    if (this.valueKind === 'unknown') {
      while (i < len && isWs(chunk.charCodeAt(i))) i += 1
      if (i >= len) return i
      const c = chunk.charCodeAt(i)
      if (c === 123 || c === 91) {
        this.valueKind = 'container'
        this.valueDepth = 1
        i += 1
      } else if (c === 34) {
        this.valueKind = 'string'
        this.inString = true
        this.escapeNext = false
        i += 1
      } else {
        this.valueKind = 'primitive'
      }
    }

    if (this.valueKind === 'string') {
      while (i < len) {
        const c = chunk.charCodeAt(i)
        if (this.escapeNext) {
          this.escapeNext = false
          i += 1
          continue
        }
        if (c === 92) {
          this.escapeNext = true
          i += 1
          continue
        }
        if (c === 34) {
          this.inString = false
          this.finishValue()
          return i + 1
        }
        i += 1
      }
      return len
    }

    if (this.valueKind === 'primitive') {
      while (i < len) {
        if (isPrimitiveTerminator(chunk.charCodeAt(i))) {
          this.finishValue()
          return i
        }
        i += 1
      }
      return len
    }

    // container (zero allocations!)
    while (i < len) {
      const c = chunk.charCodeAt(i)
      if (this.inString) {
        if (this.escapeNext) {
          this.escapeNext = false
        } else if (c === 92) {
          this.escapeNext = true
        } else if (c === 34) {
          this.inString = false
        }
        i += 1
        continue
      }
      if (c === 34) {
        this.inString = true
      } else if (c === 123 || c === 91) {
        this.valueDepth += 1
      } else if (c === 125 || c === 93) {
        this.valueDepth -= 1
        if (this.valueDepth === 0) {
          this.finishValue()
          return i + 1
        }
      }
      i += 1
    }
    return len
  }
}
