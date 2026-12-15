// Covers two queued eight-hour OOF runs plus the five-hour full-fit budget (Modal mode).
// This is a polling bound, never permission to redispatch training.
export const ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS = 64

// Colab mode enforces a 36-hour wall-clock cap strictly AFTER Wei's authorization (`authorized_at`),
// so waiting for authorization does not burn compute budget (board#714 / #663-C4b).
export {
  ACTIVE8_OOF_COLAB_POST_AUTH_CAP_HOURS,
  ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS,
  ACTIVE8_OOF_COLAB_PRE_AUTH_SAFETY_MAX_ATTEMPTS,
} from './active8OofProducerPolicy'

export function active8OofContinuationDelay(nextAttempt: number): number {
  if (!Number.isInteger(nextAttempt) || nextAttempt < 1 || nextAttempt > ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS) {
    throw new Error('active8_oof_continuation_attempt_invalid')
  }
  return Math.min(1800, 300 * 2 ** Math.min(nextAttempt - 1, 3))
}

export function active8OofColabContinuationDelay(nextAttempt: number): number {
  if (!Number.isInteger(nextAttempt) || nextAttempt < 1) {
    throw new Error('active8_oof_continuation_attempt_invalid')
  }
  return Math.min(1800, 300 * 2 ** Math.min(nextAttempt - 1, 3))
}
