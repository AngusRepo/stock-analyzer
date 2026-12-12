import { paperExecutionDate, paperExecutionNow } from './paperExecutionScope'
import { resolveTwEquitySessionPhase } from './twEquityMarketContract'
import { recordedClosure } from './twRecordedClosure'

export type BrokerQuoteWindowReason = 'open' | 'past_session' | 'closed_phase' | 'closed_day'

export type BrokerQuoteWindowResult = {
  open: boolean
  reason: BrokerQuoteWindowReason
}

function twDateFromMs(ms: number): string {
  return new Date(ms + 8 * 60 * 60_000).toISOString().slice(0, 10)
}

export async function brokerQuoteWindow(
  kv: Pick<KVNamespace, 'get'>,
  tradeDate: string,
  nowMs = paperExecutionNow(),
): Promise<BrokerQuoteWindowResult> {
  if (tradeDate !== twDateFromMs(nowMs)) {
    return { open: false, reason: 'past_session' }
  }
  if (resolveTwEquitySessionPhase(new Date(nowMs)) === 'closed') {
    return { open: false, reason: 'closed_phase' }
  }
  if (await recordedClosure(kv as KVNamespace, tradeDate)) {
    return { open: false, reason: 'closed_day' }
  }
  return { open: true, reason: 'open' }
}

export function getTwClockParts(now = paperExecutionDate()): { hour: number; minute: number } {
  return {
    hour: (now.getUTCHours() + 8) % 24,
    minute: now.getUTCMinutes(),
  }
}

export function isTwIntradayTradingMinute(
  now = paperExecutionDate(),
  options: { holiday?: boolean; delayedClose?: boolean } = {},
): boolean {
  const twNow = new Date(now.getTime() + 8 * 60 * 60_000)
  const weekday = twNow.getUTCDay()
  if (weekday === 0 || weekday === 6 || options.holiday) return false
  const minuteOfDay = twNow.getUTCHours() * 60 + twNow.getUTCMinutes()
  const closeMinute = options.delayedClose ? 13 * 60 + 33 : 13 * 60 + 30
  return minuteOfDay >= 9 * 60 && minuteOfDay <= closeMinute
}
