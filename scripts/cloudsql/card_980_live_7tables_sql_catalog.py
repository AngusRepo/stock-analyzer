#!/usr/bin/env python3
"""Card #980: Single-source, stdlib-only catalog for ALL 63 Live 7-Tables PG-native
DualSql / DualSqlSpec statements (separate from Card #953's 89-statement P0 pilot catalog).

Covers:
  - `worker/src/lib/liveIntakeHeartbeat.ts` (2 statements)
  - `ml-controller/services/execution_submission_control.py` (6 statements)
  - `ml-controller/services/live_account_snapshot.py` (2 statements)
  - `ml-controller/services/live_intake.py` (15 statements)
  - `ml-controller/services/live_intake_lease.py` (5 statements)
  - `ml-controller/services/live_ledger.py` (11 statements)
  - `ml-controller/services/live_position_alignment.py` (10 statements)
  - `ml-controller/services/broker_execution_repository.py` (12 Card #980 live-cutover additions)
"""
from __future__ import annotations

from pathlib import Path

from p0_pilot_sql_catalog import (
    PilotDualSql,
    REPO_ROOT,
    _extract_py_module_ast,
    extract_ts_dual_sql_specs,
)

CARD_980_TS_FILES: tuple[tuple[str, str], ...] = (
    ("worker/src/lib/liveIntakeHeartbeat.ts", "execution"),
)

CARD_980_PY_FILES: tuple[tuple[str, str], ...] = (
    ("ml-controller/services/execution_submission_control.py", "execution"),
    ("ml-controller/services/live_account_snapshot.py", "execution"),
    ("ml-controller/services/live_intake.py", "execution"),
    ("ml-controller/services/live_intake_lease.py", "execution"),
    ("ml-controller/services/live_ledger.py", "execution"),
    ("ml-controller/services/live_position_alignment.py", "execution"),
)

# Card #980 added 12 DualSql statements to broker_execution_repository.py beyond
# Card #953's original 22 execution pilot statements.
CARD_980_BROKER_EXECUTION_STATEMENT_IDS: frozenset[str] = frozenset(
    {
        "exec.events.for_leg",
        "exec.events.for_leg_no_order",
        "exec.intents.open_buy_symbols",
        "exec.intents.pre_submit_stats",
        "exec.intents.scope_buy_notional",
        "exec.intents.scope_buy_notional_since",
        "exec.legs.match_client_tag",
        "exec.legs.match_order_id",
        "exec.legs.unclosed_lt_active",
        "exec.legs.unclosed_lt_all",
        "exec.legs.unclosed_lte_active",
        "exec.legs.unclosed_lte_all",
    }
)


def load_all_card_980_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, PilotDualSql]:
    """Load 100% of Card #980's 63 Live-7-Tables DualSql / DualSqlSpec definitions."""
    items: list[PilotDualSql] = []
    for rel, dom in CARD_980_TS_FILES:
        items.extend(extract_ts_dual_sql_specs(rel, dom, repo_root=repo_root))
    for rel, dom in CARD_980_PY_FILES:
        mod_items, _ = _extract_py_module_ast(rel, dom, repo_root=repo_root)
        items.extend(mod_items)

    broker_items, _ = _extract_py_module_ast(
        "ml-controller/services/broker_execution_repository.py",
        "execution",
        repo_root=repo_root,
    )
    for item in broker_items:
        if item.statement_id in CARD_980_BROKER_EXECUTION_STATEMENT_IDS:
            items.append(item)

    catalog: dict[str, PilotDualSql] = {}
    for item in items:
        if item.statement_id in catalog:
            raise ValueError(f"Duplicate statement_id in Card #980 catalog: {item.statement_id}")
        if not item.d1_sql.strip():
            raise ValueError(f"Empty d1_sql in Card #980 catalog for {item.statement_id}")
        if not item.pg_sql.strip():
            raise ValueError(f"Empty pg_sql in Card #980 catalog for {item.statement_id}")
        catalog[item.statement_id] = item
    return catalog
