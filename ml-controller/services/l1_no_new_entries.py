"""Explicit no-new-entry session from an empty L1 pool (Wei 2026-12-08, board#519 option A).

The screener records why its L1 breadth pool came out empty (worker/src/lib/l1EmptyPoolReason.ts)
in the funnel run's metadata.strategyCandidatePool. Only that record turns an empty seed into a
completed no-entry session; an empty seed without it stays a pipeline error (fail closed, never a
watchlist fallback). The Worker applies the same rule in worker/src/lib/l1NoNewEntriesDay.ts.
"""
from __future__ import annotations

import json
from typing import Any

SCHEMA_VERSION = "l1-empty-pool-no-new-entries-v1"
# The label matrix itself was missing: that is absent evidence, not a market outcome.
EVIDENCE_MISSING_REASONS = frozenset({"strategy_label_matrix_missing"})


def no_new_entries_evidence(funnel_run: dict[str, Any] | None) -> dict[str, Any] | None:
    """The explicit no-entry record of one screener funnel run, or None when it is not explicit."""
    if not isinstance(funnel_run, dict) or str(funnel_run.get("status") or "") != "success":
        return None
    raw = funnel_run.get("metadata")
    try:
        metadata = json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError):
        return None
    pool = metadata.get("strategyCandidatePool") if isinstance(metadata, dict) else None
    if not isinstance(pool, dict) or pool.get("entry_decision") != "no_new_entries":
        return None
    reason = pool.get("l1_empty_reason")
    seed_count = pool.get("l1_seed_count")
    if (not isinstance(reason, str) or not reason.strip() or reason in EVIDENCE_MISSING_REASONS
            or type(seed_count) is not int or seed_count != 0):
        return None
    return {
        "schema_version": SCHEMA_VERSION,
        "entry_decision": "no_new_entries",
        "screener_run_id": str(funnel_run.get("run_id") or ""),
        "decision_universe_frozen_at": funnel_run.get("created_at"),
        "l1_empty_reason": reason,
        "regime_family": pool.get("regime_family"),
        "in_scope_strategy_count": pool.get("in_scope_strategy_count"),
        "in_scope_hits_by_strategy": pool.get("in_scope_hits_by_strategy"),
        "out_of_scope_setup_hits": pool.get("out_of_scope_setup_hits"),
    }


def load_l1_no_new_entries(*, run_date: str, ops_client=None) -> dict[str, Any] | None:
    """Read the same latest successful funnel run the seed loader reads (screener_seed_domain_shadow)."""
    if ops_client is None:
        from services.d1_domain_client import D1DataDomain, client_for_domain
        ops_client = client_for_domain(D1DataDomain.OPS)
    rows = ops_client.query(
        """
        SELECT run_id, status, created_at, metadata
          FROM screener_funnel_runs
         WHERE date = ? AND status = 'success'
         ORDER BY created_at DESC
         LIMIT 1
        """,
        [run_date],
        timeout=60,
    )
    return no_new_entries_evidence(rows[0] if rows else None)


# Card #956 (P3 ops 956-b4): Additive PG-native SQL constants (D1 runtime untouched).
# Matches SQLite `idx_screener_funnel_runs_date (date DESC, created_at DESC)` + implicit `rowid ASC`
# tie-break (`legacy_rowid ASC`) for deterministic latest-row selection.
PG_L1_NO_NEW_ENTRIES_SQL = {
    "load_l1_no_new_entries": {
        "statement_key": "ops:read:47b9d791acec396f",
        "pg_sql": (
            "SELECT run_id, status, created_at, metadata "
            "FROM ops.screener_funnel_runs "
            "WHERE date = $1 AND status = 'success' "
            "ORDER BY created_at DESC NULLS LAST, legacy_rowid ASC "
            "LIMIT 1"
        ),
    },
}
