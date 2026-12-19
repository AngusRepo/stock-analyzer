import { parseExecutionParams } from './paperExecutionParamsDaily'
import {
  computeOpeningRangeBatch,
  replayEntrySession,
  replayExitSession,
  type EntryReplayRequest,
  type ExitReplayRequest,
  type OpeningRangeRequest,
} from './opbExecutionReplay'

export async function handleOpbExecutionReplayRequest(raw: unknown): Promise<Record<string, unknown>> {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('opb_exec_replay_request_invalid')
  }
  const req = raw as Record<string, unknown>
  const mode = req.mode
  if (mode === 'params') {
    const meta = await parseExecutionParams(req.rawTradingConfig, req.rawRiskConfig)
    return { ok: true, meta }
  }
  if (mode === 'or15') {
    const res = await computeOpeningRangeBatch(req as unknown as OpeningRangeRequest)
    return { ok: true, ...res }
  }
  if (mode === 'entry') {
    const res = await replayEntrySession(req as unknown as EntryReplayRequest)
    return { ok: true, ...res }
  }
  if (mode === 'exit') {
    const res = await replayExitSession(req as unknown as ExitReplayRequest)
    return { ok: true, ...res }
  }
  throw new Error(`opb_exec_replay_mode_invalid:${String(mode)}`)
}

async function readStdinUtf8(): Promise<string> {
  const chunks: Buffer[] = []
  for await (const chunk of process.stdin) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk)
  }
  return Buffer.concat(chunks).toString('utf8')
}

async function runCli(): Promise<void> {
  try {
    const rawText = (await readStdinUtf8()).trim()
    if (!rawText) throw new Error('opb_exec_replay_stdin_empty')
    const parsed = JSON.parse(rawText)
    const result = await handleOpbExecutionReplayRequest(parsed)
    process.stdout.write(JSON.stringify(result) + '\n')
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err)
    const payload = JSON.stringify({ ok: false, error: message }) + '\n'
    process.stdout.write(payload)
    process.stderr.write(payload)
    process.exitCode = 1
  }
}

const isCliMain = (typeof require !== 'undefined' && typeof module !== 'undefined' && require.main === module)
  || (typeof process !== 'undefined'
    && Array.isArray(process.argv)
    && typeof process.argv[1] === 'string'
    && /opbExecutionReplayCli\.(?:ts|js|cjs|mjs)$/.test(process.argv[1]))

if (isCliMain) {
  void runCli()
}
