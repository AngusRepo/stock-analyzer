// Covers two queued eight-hour OOF runs plus the five-hour full-fit budget (Modal mode).
// This is a polling bound, never permission to redispatch training.
export const ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS = 64

// Colab mode enforces a 36-hour wall-clock cap strictly AFTER Wei's latest authorization (`authorized_at`),
// and a 7-day pre-authorization wall-clock cap from ticket `accepted_at` (board#714 / #663-C4b).
export {
  ACTIVE8_OOF_COLAB_AUTHORIZED_AT_MAX_FUTURE_SKEW_MS,
  ACTIVE8_OOF_COLAB_POST_AUTH_CAP_HOURS,
  ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS,
  ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_DAYS,
  ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS,
  ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_HOURS,
  ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_MS,
} from './active8OofProducerPolicy'

function active8OofContinuationBackoffSeconds(nextAttempt: number): number {
  return Math.min(1800, 300 * 2 ** Math.min(nextAttempt - 1, 3))
}

export function active8OofContinuationDelay(nextAttempt: number): number {
  if (!Number.isInteger(nextAttempt) || nextAttempt < 1 || nextAttempt > ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS) {
    throw new Error('active8_oof_continuation_attempt_invalid')
  }
  return active8OofContinuationBackoffSeconds(nextAttempt)
}

export function active8OofColabContinuationDelay(nextAttempt: number): number {
  if (!Number.isInteger(nextAttempt) || nextAttempt < 1) {
    throw new Error('active8_oof_continuation_attempt_invalid')
  }
  return active8OofContinuationBackoffSeconds(nextAttempt)
}
