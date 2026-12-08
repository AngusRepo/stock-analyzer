// Why the L1 breadth pool came out empty (Wei 2026-12-08, board#519 option A): an empty pool means no new
// entries that session, and it must say why. Read from the same strategy label matrix the run persists:
// a strategy is in scope when the L1 regime veto keeps it (regime_eligible), and hits are its strategy_hit cells.
export interface L1EmptyPoolMatrixRow {
  strategy_id: string
  strategy_hit: number
  pre_regime_setup_hit: number
  regime_eligible: number
}

export interface L1EmptyPoolReason {
  l1_empty_reason: string
  regime_family: string | null
  in_scope_strategy_count: number
  in_scope_hits_by_strategy: Record<string, number>
  out_of_scope_setup_hits: number
  entry_decision: 'no_new_entries'
}

export function l1EmptyPoolReason(
  matrix: readonly L1EmptyPoolMatrixRow[] | null | undefined,
  regimeFamily: string | null | undefined,
): L1EmptyPoolReason {
  const family = regimeFamily ? String(regimeFamily) : null
  const inScope = new Map<string, number>()
  let outOfScopeSetupHits = 0
  for (const row of matrix ?? []) {
    if (row.regime_eligible === 1) {
      inScope.set(row.strategy_id, (inScope.get(row.strategy_id) ?? 0) + (row.strategy_hit === 1 ? 1 : 0))
    } else if (row.pre_regime_setup_hit === 1) {
      outOfScopeSetupHits += 1
    }
  }
  const inScopeHits = [...inScope.values()].reduce((sum, value) => sum + value, 0)
  const reason = !matrix
    ? 'strategy_label_matrix_missing'
    : inScope.size === 0
      ? 'no_strategy_in_regime_scope'
      : inScopeHits === 0
        ? `${family ?? 'unknown'}_scope_zero_match`
        : 'in_scope_hits_removed_before_l1_seed'
  return {
    l1_empty_reason: reason,
    regime_family: family,
    in_scope_strategy_count: inScope.size,
    in_scope_hits_by_strategy: Object.fromEntries([...inScope.entries()].sort(([a], [b]) => a.localeCompare(b))),
    out_of_scope_setup_hits: outOfScopeSetupHits,
    entry_decision: 'no_new_entries',
  }
}
