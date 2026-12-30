"""Read-only production comparator for the legacy screener seed cross-domain join."""
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any, Protocol

from services.d1_domain_client import D1DataDomain, client_for_domain, shadow_client_for_domain
from services.screener_seed_domain_merge import (
    capture_screener_seed_context,
    compare_screener_seed_domain_results,
    merge_screener_seed_domains,
)


SHADOW_COMPARE_ENV = "D1_SCREENER_SEED_SHADOW_COMPARE_ENABLED"
D1_QUERY_SYMBOL_CHUNK = 80


class ReadOnlyD1Client(Protocol):
    def query(
        self,
        sql: str,
        params: list[Any] | None = None,
        timeout: float = 60.0,
    ) -> list[dict]: ...


def screener_seed_shadow_compare_enabled() -> bool:
    return os.environ.get(SHADOW_COMPARE_ENV, "").strip().lower() in {"1", "true", "yes", "on"}


def _ops_seed_rows(client: ReadOnlyD1Client, run_date: str) -> list[dict[str, Any]]:
    return client.query(
        """
        WITH latest_screener_run AS (
            SELECT run_id, created_at
              FROM screener_funnel_runs
             WHERE date = ? AND status = 'success'
             ORDER BY created_at DESC
             LIMIT 1
        ),
        candidate_seed AS (
            SELECT sfi.*,
                   ROW_NUMBER() OVER (
                       PARTITION BY sfi.symbol
                       ORDER BY CASE sfi.stage
                           WHEN 'l1_candidate_seed_after_overlay' THEN 0
                           WHEN 'final_selection' THEN 1
                           ELSE 3 END,
                           COALESCE(sfi.rank, 999999)
                   ) AS stage_preference_rank
              FROM screener_funnel_items sfi
             WHERE sfi.run_id = (SELECT run_id FROM latest_screener_run)
               AND (
                    sfi.stage = 'l1_candidate_seed_after_overlay' AND sfi.decision = 'selected'
                 OR sfi.stage = 'final_selection' AND sfi.decision = 'selected'
               )
        ),
        scoring_seed AS (
            SELECT * FROM (
                SELECT sfi.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY sfi.symbol
                           ORDER BY COALESCE(sfi.rank, 999999), sfi.created_at DESC
                       ) AS scoring_rank
                  FROM screener_funnel_items sfi
                 WHERE sfi.run_id = (SELECT run_id FROM latest_screener_run)
                   AND sfi.stage = 'scoring' AND sfi.decision = 'pass'
            ) WHERE scoring_rank = 1
        ),
        l1_seed AS (
            SELECT * FROM (
                SELECT sfi.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY sfi.symbol
                           ORDER BY COALESCE(sfi.rank, 999999), sfi.created_at DESC
                       ) AS l1_rank
                  FROM screener_funnel_items sfi
                 WHERE sfi.run_id = (SELECT run_id FROM latest_screener_run)
                   AND sfi.stage = 'l1_candidate_seed_after_overlay'
                   AND sfi.decision = 'selected'
            ) WHERE l1_rank = 1
        )
        SELECT sfi.run_id AS screener_run_id,
               (SELECT created_at FROM latest_screener_run) AS decision_universe_frozen_at,
               sfi.symbol,
               sfi.name AS seed_name,
               sfi.stage AS seed_stage,
               sfi.reason_code AS seed_reason_code,
               sfi.rank AS seed_rank,
               sfi.score_after AS seed_score,
               sfi.evidence AS seed_evidence,
               scoring.score_after AS scoring_score,
               scoring.evidence AS scoring_evidence,
               l1.evidence AS l1_evidence
          FROM candidate_seed sfi
          LEFT JOIN scoring_seed scoring ON scoring.symbol = sfi.symbol
          LEFT JOIN l1_seed l1 ON l1.symbol = sfi.symbol
         WHERE sfi.stage_preference_rank = 1
         ORDER BY COALESCE(sfi.rank, 999999), COALESCE(sfi.score_after, scoring.score_after, 0) DESC
        """,
        [run_date],
        timeout=90,
    )


def _chunks(values: list[str], size: int = D1_QUERY_SYMBOL_CHUNK) -> list[list[str]]:
    return [values[index:index + size] for index in range(0, len(values), size)]


def _core_rows(
    client: ReadOnlyD1Client,
    run_date: str,
    symbols: list[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    daily_rows: list[dict[str, Any]] = []
    stock_rows: list[dict[str, Any]] = []
    for chunk in _chunks(symbols):
        placeholders = ",".join("?" for _ in chunk)
        daily_rows.extend(client.query(
            f"""
            SELECT id, stock_id, symbol, name, sector, industry, rank, score,
                   signal, confidence, reason, watch_points, has_buy_signal,
                   current_price, foreign_net_5d, trust_net_5d, rsi14, macd_hist,
                   sector_rank, market_segment, recommendation_lane, eligible_for_ml,
                   eligible_for_pending_buy, alpha_context, alpha_allocation,
                   ml_vote_summary, score_components
              FROM daily_recommendations
             WHERE date = ? AND symbol IN ({placeholders})
            """,
            [run_date, *chunk],
            timeout=90,
        ))
        stock_rows.extend(client.query(
            f"""
            SELECT id AS stock_id, symbol, name, sector,
                   COALESCE(listing_market, market) AS market
              FROM stocks
             WHERE symbol IN ({placeholders})
            """,
            chunk,
            timeout=90,
        ))
    return daily_rows, stock_rows



def load_screener_seed_domain_rows(
    *,
    run_date: str,
    ops_client: ReadOnlyD1Client | None = None,
    core_client: ReadOnlyD1Client | None = None,
    captured_context: dict | None = None,
) -> list[dict[str, Any]]:
    """Load the production screener seed from its formal Ops/Core owners."""
    read_started_at = datetime.now(timezone.utc).isoformat()
    ops_reader = ops_client or client_for_domain(D1DataDomain.OPS)
    core_reader = core_client or client_for_domain(D1DataDomain.CORE)
    ops_rows = _ops_seed_rows(ops_reader, run_date)
    symbols = sorted({str(row.get("symbol") or "").strip() for row in ops_rows if row.get("symbol")})
    daily_rows, stock_rows = _core_rows(core_reader, run_date, symbols)
    merged = merge_screener_seed_domains(
        ops_seed_rows=ops_rows,
        daily_rows=daily_rows,
        stock_rows=stock_rows,
        run_date=run_date,
    )
    if captured_context is not None:
        try:
            packet = capture_screener_seed_context(run_date=run_date, ops_seed_rows=ops_rows,
                daily_rows=daily_rows, stock_rows=stock_rows, merged_rows=merged,
                read_started_at=read_started_at)
        except Exception as exc:
            # Optional evidence capture cannot erase valid formal rows. A
            # failed packet cannot be used as paired NAV or replay authority.
            from services.paired_nav_collection import shadow_failure
            packet = shadow_failure("screener_seed_context", exc)
        captured_context.update(packet)
    return merged


def run_screener_seed_domain_shadow_comparison(
    *,
    run_date: str,
    legacy_rows: list[dict[str, Any]],
    ops_client: ReadOnlyD1Client | None = None,
    core_client: ReadOnlyD1Client | None = None,
) -> dict[str, Any]:
    """Compare real split-domain rows while preserving legacy rows as authority."""
    ops_reader = ops_client or shadow_client_for_domain("ops")
    core_reader = core_client or shadow_client_for_domain("core")
    ops_rows = _ops_seed_rows(ops_reader, run_date)
    symbols = sorted({str(row.get("symbol") or "").strip() for row in ops_rows if row.get("symbol")})
    daily_rows, stock_rows = _core_rows(core_reader, run_date, symbols)
    split_rows = merge_screener_seed_domains(
        ops_seed_rows=ops_rows,
        daily_rows=daily_rows,
        stock_rows=stock_rows,
        run_date=run_date,
    )
    result = compare_screener_seed_domain_results(legacy_rows, split_rows)
    return {
        **result,
        "run_date": run_date,
        "ops_seed_count": len(ops_rows),
        "core_daily_count": len(daily_rows),
        "core_stock_count": len(stock_rows),
        "authoritative_output": "legacy_unchanged",
    }


# ── Card #955 Batch 955-ng (P2 market+core Phase 1): PG-native SQL (additive; D1 unchanged) ──

OPS_SCREENER_SEED_ROWS_PG_SQL = """
WITH latest_screener_run AS (
    SELECT run_id, created_at
      FROM ops.screener_funnel_runs
     WHERE date = $1 AND status = 'success'
     ORDER BY created_at DESC NULLS LAST, run_id ASC
     LIMIT 1
),
candidate_seed AS (
    SELECT sfi.*,
           ROW_NUMBER() OVER (
               PARTITION BY sfi.symbol
               ORDER BY CASE sfi.stage
                   WHEN 'l1_candidate_seed_after_overlay' THEN 0
                   WHEN 'final_selection' THEN 1
                   ELSE 3 END ASC,
                   COALESCE(sfi.rank, 999999) ASC,
                   sfi.id ASC
           ) AS stage_preference_rank
      FROM ops.screener_funnel_items sfi
     WHERE sfi.run_id = (SELECT run_id FROM latest_screener_run)
       AND (
            sfi.stage = 'l1_candidate_seed_after_overlay' AND sfi.decision = 'selected'
         OR sfi.stage = 'final_selection' AND sfi.decision = 'selected'
       )
),
scoring_seed AS (
    SELECT * FROM (
        SELECT sfi.*,
               ROW_NUMBER() OVER (
                   PARTITION BY sfi.symbol
                   ORDER BY COALESCE(sfi.rank, 999999) ASC,
                            sfi.created_at DESC NULLS LAST,
                            sfi.id ASC
               ) AS scoring_rank
          FROM ops.screener_funnel_items sfi
         WHERE sfi.run_id = (SELECT run_id FROM latest_screener_run)
           AND sfi.stage = 'scoring' AND sfi.decision = 'pass'
    ) AS scoring_ranked WHERE scoring_rank = 1
),
l1_seed AS (
    SELECT * FROM (
        SELECT sfi.*,
               ROW_NUMBER() OVER (
                   PARTITION BY sfi.symbol
                   ORDER BY COALESCE(sfi.rank, 999999) ASC,
                            sfi.created_at DESC NULLS LAST,
                            sfi.id ASC
               ) AS l1_rank
          FROM ops.screener_funnel_items sfi
         WHERE sfi.run_id = (SELECT run_id FROM latest_screener_run)
           AND sfi.stage = 'l1_candidate_seed_after_overlay'
           AND sfi.decision = 'selected'
    ) AS l1_ranked WHERE l1_rank = 1
)
SELECT sfi.run_id AS screener_run_id,
       (SELECT created_at FROM latest_screener_run) AS decision_universe_frozen_at,
       sfi.symbol,
       sfi.name AS seed_name,
       sfi.stage AS seed_stage,
       sfi.reason_code AS seed_reason_code,
       sfi.rank AS seed_rank,
       sfi.score_after AS seed_score,
       sfi.evidence AS seed_evidence,
       scoring.score_after AS scoring_score,
       scoring.evidence AS scoring_evidence,
       l1.evidence AS l1_evidence
  FROM candidate_seed sfi
  LEFT JOIN scoring_seed scoring ON scoring.symbol = sfi.symbol
  LEFT JOIN l1_seed l1 ON l1.symbol = sfi.symbol
 WHERE sfi.stage_preference_rank = 1
 ORDER BY COALESCE(sfi.rank, 999999) ASC,
          COALESCE(sfi.score_after, scoring.score_after, 0) DESC,
          sfi.symbol ASC,
          sfi.id ASC
""".strip()


def build_core_daily_recommendations_rows_pg_sql(symbol_count: int) -> str:
    """Build PG-native core.daily_recommendations lookup for `_core_rows`."""
    n = int(symbol_count)
    if n <= 0:
        raise ValueError("symbol_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(2, n + 2))
    return (
        "SELECT id, stock_id, symbol, name, sector, industry, rank, score, "
        "signal, confidence, reason, watch_points, has_buy_signal, "
        "current_price, foreign_net_5d, trust_net_5d, rsi14, macd_hist, "
        "sector_rank, market_segment, recommendation_lane, eligible_for_ml, "
        "eligible_for_pending_buy, alpha_context, alpha_allocation, "
        "ml_vote_summary, score_components "
        "FROM core.daily_recommendations "
        f"WHERE date = $1 AND symbol IN ({placeholders}) "
        "ORDER BY id ASC"
    )


def build_core_stocks_rows_pg_sql(symbol_count: int) -> str:
    """Build PG-native core.stocks lookup for `_core_rows`."""
    n = int(symbol_count)
    if n <= 0:
        raise ValueError("symbol_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(1, n + 1))
    return (
        "SELECT id AS stock_id, symbol, name, sector, "
        "COALESCE(listing_market, market) AS market "
        "FROM core.stocks "
        f"WHERE symbol IN ({placeholders}) "
        "ORDER BY id ASC"
    )
