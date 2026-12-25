"""Persist external PBO audits into the existing pbo_results table."""

from __future__ import annotations

import json
from typing import Any

from services.d1_domain_client import D1DataDomain, client_for_domain
from services.pg_native_routing import DualSql, routed_execute

PBO_AUDIT_UPSERT_PG_SQL = (
    "INSERT INTO research.pbo_results "
    "(run_date, source, n_partitions, n_combinations, n_trades, "
    "pbo, n_oos_negative, oos_mean_return, is_mean_return, degradation, "
    "go_live_verdict, verdict_reason, raw_details) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) "
    "ON CONFLICT (run_date, source) DO UPDATE SET "
    "n_partitions = EXCLUDED.n_partitions, n_combinations = EXCLUDED.n_combinations, "
    "n_trades = EXCLUDED.n_trades, pbo = EXCLUDED.pbo, "
    "n_oos_negative = EXCLUDED.n_oos_negative, oos_mean_return = EXCLUDED.oos_mean_return, "
    "is_mean_return = EXCLUDED.is_mean_return, degradation = EXCLUDED.degradation, "
    "go_live_verdict = EXCLUDED.go_live_verdict, verdict_reason = EXCLUDED.verdict_reason, "
    "raw_details = EXCLUDED.raw_details, "
    "created_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"
)


PBO_AUDIT_UPSERT_D1_SQL = """
        INSERT OR REPLACE INTO pbo_results
        (run_date, source, n_partitions, n_combinations, n_trades,
         pbo, n_oos_negative, oos_mean_return, is_mean_return, degradation,
         go_live_verdict, verdict_reason, raw_details)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """

PBO_AUDIT_UPSERT_SQL = DualSql(
    statement_id="research.pbo_audit.upsert",
    d1_sql=PBO_AUDIT_UPSERT_D1_SQL,
    pg_sql=PBO_AUDIT_UPSERT_PG_SQL,
)


def build_pbo_audit_insert(
    *,
    run_date: str,
    source: str,
    audit: dict[str, Any],
) -> tuple[str, list[Any]]:
    raw_details = {
        "origin": source,
        "method": audit.get("method") or "unknown",
        "n_candidates": int(audit.get("n_candidates") or 0),
        "selected_strategy_counts": audit.get("selected_strategy_counts") or {},
        "audit": audit,
    }
    sql = PBO_AUDIT_UPSERT_D1_SQL
    params = [
        run_date,
        source,
        int(audit.get("n_partitions") or 0),
        int(audit.get("n_combinations") or 0),
        0,
        float(audit.get("pbo") if audit.get("pbo") is not None else 1.0),
        int(audit.get("n_oos_negative") or 0),
        float(audit.get("oos_mean_return") or 0.0),
        float(audit.get("is_mean_return") or 0.0),
        float(audit.get("degradation") or 0.0),
        str(audit.get("go_live_verdict") or "FAIL"),
        str(audit.get("verdict_reason") or ""),
        json.dumps(raw_details, ensure_ascii=False),
    ]
    return sql, params


def persist_pbo_audit(
    *,
    run_date: str,
    source: str,
    audit: dict[str, Any],
) -> dict[str, Any]:
    sql, params = build_pbo_audit_insert(run_date=run_date, source=source, audit=audit)
    research_client = client_for_domain(D1DataDomain.RESEARCH)
    result = routed_execute(
        "research",
        lambda ex_sql, ex_params=None: research_client.execute(ex_sql, params=ex_params),
        DualSql(
            statement_id=PBO_AUDIT_UPSERT_SQL.statement_id,
            d1_sql=sql,
            pg_sql=PBO_AUDIT_UPSERT_SQL.pg_sql,
        ),
        params,
    )
    return {
        "status": "success",
        "source": source,
        "run_date": run_date,
        "meta": result.get("meta", {}),
    }
