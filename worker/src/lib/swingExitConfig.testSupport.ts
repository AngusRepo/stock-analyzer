/** trading:config.exit swing fields for test KV configs. The Worker requires them in every operating
 * mode and has no default (Paper's deployed entry owner is the swing policy); these are the pre-R33
 * ORL rules (-8% stop, 20 sessions). */
export const SWING_EXIT_KV = { swingHardStopPct: -.08, swingMaxHoldSessions: 20 }
export const withSwingExit = <T extends { exit?: unknown }>(cfg: T): T =>
  ({ ...cfg, exit: { ...(cfg.exit as object | undefined), ...SWING_EXIT_KV } })
