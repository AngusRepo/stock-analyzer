"""Persistence helpers for promotion-grade backtest replay results."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from services.bounded_json import BACKTEST_EVIDENCE_MAX_UTF8_BYTES, bounded_json_dumps
from services.backtest_trade_evidence import (
    build_backtest_portfolio_return_evidence,
    build_backtest_trade_evidence,
)
from services.d1_domain_client import D1DataDomain, client_for_domain
from services.pg_d1_adapter import advisory_lock, with_domain_transaction
from services.pg_native_routing import DualSql, routed_execute, routed_query

REPLAY_BACKTEST_INSERT_PG_SQL = (
    "INSERT INTO research.backtest_results "
    "(run_date, strategy, timerange, total_trades, win_rate, "
    "sharpe, sortino, calmar, max_drawdown, cagr, "
    "profit_factor, expectancy, raw_results) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) "
    "ON CONFLICT DO NOTHING"
)

REPLAY_BACKTEST_INSERT_D1_SQL = """
        INSERT OR IGNORE INTO backtest_results
        (run_date, strategy, timerange, total_trades, win_rate,
         sharpe, sortino, calmar, max_drawdown, cagr,
         profit_factor, expectancy, raw_results)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """

REPLAY_BACKTEST_INSERT_SQL = DualSql(
    statement_id="research.backtest_store.insert_ignore",
    d1_sql=REPLAY_BACKTEST_INSERT_D1_SQL,
    pg_sql=REPLAY_BACKTEST_INSERT_PG_SQL,
)

REPLAY_BACKTEST_LOOKUP_SQL = DualSql(
    statement_id="research.backtest_store.find_existing",
    d1_sql="""
        SELECT id, raw_results
        FROM backtest_results
        WHERE run_date = ? AND strategy = ? AND timerange = ?
        LIMIT 1
        """,
    pg_sql=(
        "SELECT id, raw_results FROM research.backtest_results "
        "WHERE run_date = $1 AND strategy = $2 AND timerange = $3 LIMIT 1"
    ),
)
_REPLAY_BACKTEST_LOOKUP_SQL = REPLAY_BACKTEST_LOOKUP_SQL


def _num(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _trade_to_dict(trade: Any) -> dict[str, Any]:
    return {
        "symbol": getattr(trade, "symbol", None),
        "entry_date": getattr(trade, "entry_date", None),
        "exit_date": getattr(trade, "exit_date", None),
        "entry_price": _num(getattr(trade, "entry_price", 0.0)),
        "exit_price": _num(getattr(trade, "exit_price", 0.0)),
        "shares": int(getattr(trade, "shares", 0) or 0),
        "profit_ratio": _num(getattr(trade, "profit_ratio", 0.0)),
        "exit_reason": getattr(trade, "exit_reason", None),
        "days_held": int(getattr(trade, "days_held", 0) or 0),
        "entry_regime": getattr(trade, "entry_regime", None),
    }


def build_replay_backtest_insert(
    metrics: Any,
    *,
    run_date: str | None = None,
    strategy: str | None = None,
    parity_audit: dict[str, Any] | None = None,
    validation_packet: dict[str, Any] | None = None,
    metric_explanations: list[dict[str, Any]] | None = None,
    strategy_lab_record: dict[str, Any] | None = None,
    walk_forward: dict[str, Any] | None = None,
) -> tuple[str, list[Any]]:
    run_date = run_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    mode = str(getattr(metrics, "mode", "") or "unknown").upper()
    trades = [_trade_to_dict(t) for t in (getattr(metrics, "trades", None) or [])]
    equity_curve = list(getattr(metrics, "equity_curve", None) or [])
    raw = {
        "mode": mode,
        "source": "backtest_replay",
        "summary": {
            "total_trades": int(getattr(metrics, "total_trades", 0) or 0),
            "win_rate": _num(getattr(metrics, "win_rate", 0.0)),
            "sharpe": _num(getattr(metrics, "sharpe", 0.0)),
            "sortino": _num(getattr(metrics, "sortino", 0.0)),
            "calmar": _num(getattr(metrics, "calmar", 0.0)),
            "max_drawdown": _num(getattr(metrics, "max_drawdown", 1.0), 1.0),
            "profit_factor": _num(getattr(metrics, "profit_factor", 0.0)),
            "expectancy": _num(getattr(metrics, "expectancy", 0.0)),
            "cagr": _num(getattr(metrics, "cagr", 0.0)),
        },
        "per_regime": getattr(metrics, "per_regime", {}) or {},
        "realism_warnings": getattr(metrics, "realism_warnings", []) or [],
        "absolute_confidence": getattr(metrics, "absolute_confidence", None),
        "sanity_flags": getattr(metrics, "sanity_flags", []) or [],
        "parity_audit": parity_audit or {},
        "partition_returns": getattr(metrics, "partition_returns", []) or [],
        "validation_packet": validation_packet or {},
        "metric_explanations": metric_explanations or [],
        "strategy_lab_record": strategy_lab_record or {},
        "walk_forward": walk_forward or {},
        "trade_evidence": build_backtest_trade_evidence(trades),
        "trades": trades[:100],
        "trades_complete": len(trades) <= 100,
    }
    if equity_curve:
        raw["portfolio_return_evidence"] = build_backtest_portfolio_return_evidence(
            equity_curve,
            initial_capital=_num(getattr(metrics, "initial_capital", 0.0)),
        )
    exact_keys = ["trade_evidence"]
    if "portfolio_return_evidence" in raw:
        exact_keys.append("portfolio_return_evidence")
    raw_json = bounded_json_dumps(
        raw,
        max_utf8_bytes=BACKTEST_EVIDENCE_MAX_UTF8_BYTES,
        preserve_exact_keys=tuple(exact_keys),
    )
    sql = REPLAY_BACKTEST_INSERT_D1_SQL
    params = [
        run_date,
        strategy or f"replay_mode_{mode.lower()}",
        f"{getattr(metrics, 'start_date', '')}~{getattr(metrics, 'end_date', '')}",
        int(getattr(metrics, "total_trades", 0) or 0),
        _num(getattr(metrics, "win_rate", 0.0)),
        _num(getattr(metrics, "sharpe", 0.0)),
        _num(getattr(metrics, "sortino", 0.0)),
        _num(getattr(metrics, "calmar", 0.0)),
        _num(getattr(metrics, "max_drawdown", 1.0), 1.0),
        _num(getattr(metrics, "cagr", 0.0)),
        _num(getattr(metrics, "profit_factor", 0.0)),
        _num(getattr(metrics, "expectancy", 0.0)),
        raw_json,
    ]
    return sql, params


def persist_replay_backtest(
    metrics: Any,
    *,
    run_date: str | None = None,
    parity_audit: dict[str, Any] | None = None,
    validation_packet: dict[str, Any] | None = None,
    metric_explanations: list[dict[str, Any]] | None = None,
    strategy_lab_record: dict[str, Any] | None = None,
    walk_forward: dict[str, Any] | None = None,
) -> dict[str, Any]:
    research_client = client_for_domain(D1DataDomain.RESEARCH)

    sql, params = build_replay_backtest_insert(
        metrics,
        run_date=run_date,
        parity_audit=parity_audit,
        validation_packet=validation_packet,
        metric_explanations=metric_explanations,
        strategy_lab_record=strategy_lab_record,
        walk_forward=walk_forward,
    )
    with with_domain_transaction(
        "research",
        [advisory_lock("research", f"research:backtest_results:{params[0]}:{params[1]}:{params[2]}")],
    ):
        existing = routed_query(
            "research",
            lambda q_sql, q_params=None: research_client.query(q_sql, q_params, timeout=60.0),
            _REPLAY_BACKTEST_LOOKUP_SQL,
            params[:3],
            timeout=60.0,
        )
        if existing:
            if str(existing[0].get("raw_results") or "") != str(params[-1]):
                raise RuntimeError(
                    "immutable_backtest_evidence_conflict:"
                    f"run_date={params[0]}:strategy={params[1]}:timerange={params[2]}"
                )
            return {
                "success": True,
                "idempotent": True,
                "existing_row_id": existing[0].get("id"),
                "rows_written": 0,
            }
        result = routed_execute(
            "research",
            lambda ex_sql, ex_params=None: research_client.execute(ex_sql, params=ex_params, timeout=60.0),
            DualSql(
                statement_id=REPLAY_BACKTEST_INSERT_SQL.statement_id,
                d1_sql=sql,
                pg_sql=REPLAY_BACKTEST_INSERT_SQL.pg_sql,
            ),
            params,
            timeout=60.0,
        )
        return {**result, "idempotent": False}
