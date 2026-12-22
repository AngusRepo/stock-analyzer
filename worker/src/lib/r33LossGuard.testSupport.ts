import { readFileSync } from 'node:fs'
import type { P5LossGuardPolicy } from './riskChecks/p5Losses'

/** Confirmed 12/7 R33 cutover circuit.lossGuard (Wei 2026-12-02) read from the cutover change file. */
export const R33_LOSS_GUARD: P5LossGuardPolicy = JSON.parse(
  readFileSync(new URL('../../../tools/archive/r33_cutover_config_changes_20261207.json', import.meta.url), 'utf8'),
).set['trading:config.circuit.lossGuard']

export const withR33LossGuard = <T extends { circuit?: unknown }>(cfg: T): T => ({
  ...cfg,
  circuit: { ...(cfg.circuit as object | undefined), lossGuard: structuredClone(R33_LOSS_GUARD) },
})
