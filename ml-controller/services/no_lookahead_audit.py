"""Fail-closed point-in-time invariants shared by runtime and audit CLI."""
from __future__ import annotations

from typing import Any, Callable

QueryFn = Callable[[str, list[Any] | None, float], list[dict[str, Any]]]
CANONICAL_LABEL_VERSION = "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"

CHECKS: tuple[tuple[str, str, list[Any]], ...] = (
    ("active8_oof", """
        SELECT COUNT(*) AS violations FROM active8_oof_predictions
         WHERE train_end >= prediction_date
            OR test_start > prediction_date
            OR test_end < prediction_date
            OR label_known_date <= prediction_date
    """, []),
    ("l4_oof", """
        SELECT COUNT(*) AS violations FROM l4_oof_predictions
         WHERE trained_until >= prediction_date
    """, []),
    ("allocator_oof", """
        SELECT COUNT(*) AS violations FROM allocator_ev_oof_snapshots
         WHERE s12_asof_date > snapshot_date
            OR label_known_date <= snapshot_date
    """, []),
    ("price_horizon", """
        SELECT COUNT(*) AS violations FROM price_horizon_labels_v1
         WHERE entry_date <= price_date
            OR exit_date < entry_date
            OR outcome_known_date < exit_date
    """, []),
    ("fundamental_pit", """
        SELECT COUNT(*) AS violations FROM canonical_fundamental_features
         WHERE available_date > as_of_date
    """, []),
    ("allocator_native_l4", """
        SELECT COUNT(*) AS violations FROM allocator_ev_feature_snapshots
         WHERE json_extract(alpha_allocation,'$.l4_alpha_ev.trained_until') IS NOT NULL
           AND json_extract(alpha_allocation,'$.l4_alpha_ev.trained_until') >= snapshot_date
    """, []),
    ("allocator_native_source_date", """
        SELECT COUNT(*) AS violations FROM allocator_ev_feature_snapshots
         WHERE source_recommendation_date IS NOT NULL
           AND source_recommendation_date > snapshot_date
    """, []),
    ("canonical_prediction_label", """
        SELECT COUNT(*) AS violations FROM predictions
         WHERE verification_label_schema_version=?
           AND (
             prediction_date IS NULL
             OR verification_label_end_date < prediction_date
             OR verification_label_known_date <= prediction_date
           )
    """, [CANONICAL_LABEL_VERSION]),
    # Rows past the 120-day hot window: the retention drain counts their violations into
    # prediction_cold_stats_v1 (same predicate) in the batch that deletes them.
    ("canonical_prediction_label_archived", """
        SELECT COALESCE(SUM(label_v4_violations), 0) AS violations FROM prediction_cold_stats_v1
    """, []),
    ("canonical_selection_label", """
        SELECT COUNT(*) AS violations FROM canonical_selection_labels_v4
         WHERE entry_date <= signal_date
            OR exit_date < entry_date
            OR outcome_known_date < exit_date
            OR date(created_at) < outcome_known_date
    """, []),
    ("strategy_matrix_lineage", """
        SELECT COUNT(*) AS violations
          FROM strategy_label_matrix_v4 m
          LEFT JOIN selection_reference_snapshots_v1 r
            ON r.signal_date=m.signal_date
           AND r.symbol=m.symbol
           AND r.producer_run_id=m.producer_run_id
         WHERE r.symbol IS NULL
            OR r.strategy_matrix_status <> 'ready'
            OR m.strategy_registry_checksum <> r.strategy_registry_checksum
    """, []),
)


def run_audit(query_fn: QueryFn) -> dict[str, Any]:
    checks: list[dict[str, Any]] = []
    for name, sql, params in CHECKS:
        try:
            rows = query_fn(sql, params or None, 120.0)
            if not rows or "violations" not in rows[0]:
                raise RuntimeError("missing_violation_count")
            violations = int(rows[0]["violations"])
            checks.append({
                "name": name,
                "violations": violations,
                "status": "PASS" if violations == 0 else "FAIL",
            })
        except Exception as exc:
            checks.append({
                "name": name,
                "violations": None,
                "status": "ERROR",
                "error": f"{type(exc).__name__}:{exc}",
            })
    failed = [row["name"] for row in checks if row["status"] != "PASS"]
    return {
        "schema_version": "selection-chain-no-lookahead-audit-v1",
        "decision": "PASS" if not failed else "FAIL",
        "failed_checks": failed,
        "checks": checks,
    }


# ── Card #954 (P1 learning Batch 5): PG-native SQL (additive; D1 unchanged) ──

NO_LOOKAHEAD_AUDIT_CHECKS_PG: tuple[tuple[str, str, list[Any]], ...] = (
    ("active8_oof", """
SELECT COUNT(*)::bigint AS violations
  FROM learning.active8_oof_predictions
 WHERE train_end >= prediction_date
    OR test_start > prediction_date
    OR test_end < prediction_date
    OR label_known_date <= prediction_date
""".strip(), []),
    ("l4_oof", """
SELECT COUNT(*)::bigint AS violations
  FROM learning.l4_oof_predictions
 WHERE trained_until >= prediction_date
""".strip(), []),
    ("allocator_oof", """
SELECT COUNT(*)::bigint AS violations
  FROM learning.allocator_ev_oof_snapshots
 WHERE s12_asof_date > snapshot_date
    OR label_known_date <= snapshot_date
""".strip(), []),
    ("price_horizon", """
SELECT COUNT(*)::bigint AS violations
  FROM learning.price_horizon_labels_v1
 WHERE entry_date <= price_date
    OR exit_date < entry_date
    OR outcome_known_date < exit_date
""".strip(), []),
    ("fundamental_pit", """
SELECT COUNT(*)::bigint AS violations
  FROM market.canonical_fundamental_features
 WHERE available_date > as_of_date
""".strip(), []),
    ("allocator_native_l4", """
WITH parsed AS MATERIALIZED (
  SELECT snapshot_date,
         CASE WHEN sv_compat.json_valid(alpha_allocation) THEN alpha_allocation::jsonb END AS alloc_j
    FROM learning.allocator_ev_feature_snapshots
)
SELECT COUNT(*)::bigint AS violations
  FROM parsed
 WHERE (alloc_j #>> '{l4_alpha_ev,trained_until}') IS NOT NULL
   AND (alloc_j #>> '{l4_alpha_ev,trained_until}') >= snapshot_date
""".strip(), []),
    ("allocator_native_source_date", """
SELECT COUNT(*)::bigint AS violations
  FROM learning.allocator_ev_feature_snapshots
 WHERE source_recommendation_date IS NOT NULL
   AND source_recommendation_date > snapshot_date
""".strip(), []),
    ("canonical_prediction_label", """
SELECT COUNT(*)::bigint AS violations
  FROM learning.predictions
 WHERE verification_label_schema_version = $1
   AND (
     prediction_date IS NULL
     OR verification_label_end_date < prediction_date
     OR verification_label_known_date <= prediction_date
   )
""".strip(), [CANONICAL_LABEL_VERSION]),
    ("canonical_prediction_label_archived", """
SELECT COALESCE(SUM(label_v4_violations), 0)::bigint AS violations
  FROM learning.prediction_cold_stats_v1
""".strip(), []),
    ("canonical_selection_label", """
SELECT COUNT(*)::bigint AS violations
  FROM learning.canonical_selection_labels_v4
 WHERE entry_date <= signal_date
    OR exit_date < entry_date
    OR outcome_known_date < exit_date
    OR sv_compat.sqlite_date(created_at) < outcome_known_date
""".strip(), []),
    ("strategy_matrix_lineage", """
SELECT COUNT(*)::bigint AS violations
  FROM learning.strategy_label_matrix_v4 m
  LEFT JOIN learning.selection_reference_snapshots_v1 r
    ON r.signal_date = m.signal_date
   AND r.symbol = m.symbol
   AND r.producer_run_id = m.producer_run_id
 WHERE r.symbol IS NULL
    OR r.strategy_matrix_status <> 'ready'
    OR m.strategy_registry_checksum <> r.strategy_registry_checksum
""".strip(), []),
)
