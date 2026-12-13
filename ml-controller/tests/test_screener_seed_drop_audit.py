"""Unit, pipeline, and callback tests for screener_seed_drop_audit (board#95 / HL2-1g)."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from datetime import datetime, timezone
import logging

import pytest

from graphs import daily_pipeline_v2 as pipeline_v2
from routers import pipeline as pipeline_router
from services import screener_seed_domain_merge as merge_svc
from services import screener_seed_domain_shadow as shadow_svc
from services import screener_seed_drop_audit as audit_svc

RUN_DATE = "2026-12-11"
RUN_ID = "scr-20261211-001"
FROZEN_AT = "2026-12-11T08:00:00Z"


def _seed(symbol: str, rank: int, *, stage: str = "l1_candidate_seed_after_overlay", seed_evidence=None) -> dict:
    return {
        "screener_run_id": RUN_ID,
        "decision_universe_frozen_at": FROZEN_AT,
        "symbol": symbol,
        "seed_name": f"Name-{symbol}",
        "seed_stage": stage,
        "seed_reason_code": "selected",
        "seed_rank": rank,
        "seed_score": float(100 - rank),
        "seed_evidence": seed_evidence,
        "scoring_evidence": None,
        "l1_evidence": None,
    }


def _fixture_inputs() -> tuple[list[dict], list[dict], list[dict]]:
    ops_seed_rows = [
        _seed("2330", 1),          # normal stock (id from daily + stocks)
        _seed("2317", 2),          # normal stock (id ONLY from stock_rows, absent from daily_rows)
        _seed("7777", 3),          # new listing missing from stocks & daily -> no_stock_id
        _seed("7778", 4),          # present in daily_rows with stock_id=None, missing from stocks -> no_stock_id
        _seed("6888", 5),          # emerging stock with valid stock_id -> excluded_emerging
        _seed("   ", 6),           # blank symbol -> blank_symbol_rows
        _seed("2330", 7),          # duplicate of kept symbol
        _seed("7777", 8),          # duplicate of dropped no_stock_id symbol
    ]
    daily_rows = [
        {"id": 101, "symbol": "2330", "stock_id": 1, "market_segment": "LISTED", "recommendation_lane": "tradable"},
        {"id": 102, "symbol": "7778", "stock_id": None, "market_segment": "LISTED", "recommendation_lane": "tradable"},
    ]
    stock_rows = [
        {"stock_id": 1, "symbol": "2330", "name": "TSMC", "market": "TWSE", "sector": "Semi"},
        {"stock_id": 2, "symbol": "2317", "name": "HonHai", "market": "TWSE", "sector": "Elec"},
        {"stock_id": 9, "symbol": "6888", "name": "EmgCo", "market": "EMERGING", "sector": "Bio"},
    ]
    return ops_seed_rows, daily_rows, stock_rows


def test_audit_seed_drops_with_real_merge_accounts_for_all_categories_and_preserves_inputs():
    """Design §5.1: real merge_screener_seed_domains, every category verified, inputs unmutated."""
    ops_seed_rows, daily_rows, stock_rows = _fixture_inputs()
    merged_rows = merge_svc.merge_screener_seed_domains(
        ops_seed_rows=ops_seed_rows,
        daily_rows=daily_rows,
        stock_rows=stock_rows,
        run_date=RUN_DATE,
    )
    snap = deepcopy((ops_seed_rows, daily_rows, stock_rows, merged_rows))

    result = audit_svc.audit_seed_drops(
        ops_seed_rows=ops_seed_rows,
        daily_rows=daily_rows,
        stock_rows=stock_rows,
        merged_rows=merged_rows,
    )

    assert (ops_seed_rows, daily_rows, stock_rows, merged_rows) == snap
    assert result == {
        "schema_version": audit_svc.SCHEMA,
        "status": "balanced",
        "seed_rows": 8,
        "merged_rows": 3,  # 2330 (x2) + 2317
        "blank_symbol_rows": 1,
        "duplicate_symbol_rows": 2,  # 2330 + 7777
        "dropped_no_stock_id_count": 2,
        "dropped_no_stock_id_symbols": ["7777", "7778"],
        "dropped_no_stock_id_seed_ranks": {"7777": 3, "7778": 4},
        "excluded_emerging_count": 1,
    }


def test_audit_seed_drops_flags_unbalanced_when_kept_stock_missing_or_extra_merged_symbol():
    """Design §5.1: missing non-emerging row with stock_id OR extra merged symbol -> unbalanced."""
    ops_seed_rows, daily_rows, stock_rows = _fixture_inputs()
    merged_rows = merge_svc.merge_screener_seed_domains(
        ops_seed_rows=ops_seed_rows,
        daily_rows=daily_rows,
        stock_rows=stock_rows,
        run_date=RUN_DATE,
    )

    # Remove 2317 (has stock_id=2 in stock_rows and is NOT emerging) -> unbalanced.
    missing_kept = [r for r in merged_rows if r["symbol"] != "2317"]
    res_missing = audit_svc.audit_seed_drops(
        ops_seed_rows=ops_seed_rows, daily_rows=daily_rows, stock_rows=stock_rows, merged_rows=missing_kept,
    )
    assert res_missing["status"] == "unbalanced"
    assert res_missing["excluded_emerging_count"] == 1
    assert res_missing["dropped_no_stock_id_symbols"] == ["7777", "7778"]

    # Add an extra symbol not in ops_seed_rows -> unbalanced.
    extra_merged = list(merged_rows) + [dict(merged_rows[0], symbol="9999", stock_id=999)]
    res_extra = audit_svc.audit_seed_drops(
        ops_seed_rows=ops_seed_rows, daily_rows=daily_rows, stock_rows=stock_rows, merged_rows=extra_merged,
    )
    assert res_extra["status"] == "unbalanced"

    # Row-count conserved (3 rows) but symbol composition swapped (2330 x1 + 2317 x2 instead of 2330 x2 + 2317 x1) -> unbalanced.
    swapped_merged = [r for r in merged_rows if r["symbol"] == "2330"][:1] + [
        r for r in merged_rows if r["symbol"] == "2317"
    ] * 2
    assert len(swapped_merged) == len(merged_rows)
    res_swapped = audit_svc.audit_seed_drops(
        ops_seed_rows=ops_seed_rows, daily_rows=daily_rows, stock_rows=stock_rows, merged_rows=swapped_merged,
    )
    assert res_swapped["status"] == "unbalanced"


def test_node_load_inputs_capture_and_replay_produce_identical_audit_and_log_warning(monkeypatch, caplog):
    """Design §5.2: first capture and async replay paths yield identical audit + warning on drops."""
    ops_seed_rows, daily_rows, stock_rows = _fixture_inputs()
    merged_rows = merge_svc.merge_screener_seed_domains(
        ops_seed_rows=ops_seed_rows, daily_rows=daily_rows, stock_rows=stock_rows, run_date=RUN_DATE,
    )
    packet = merge_svc.capture_screener_seed_context(
        run_date=RUN_DATE,
        ops_seed_rows=ops_seed_rows,
        daily_rows=daily_rows,
        stock_rows=stock_rows,
        merged_rows=merged_rows,
        read_started_at=datetime.now(timezone.utc).isoformat(),
    )

    def fake_load_seed(*, run_date: str, captured_context: dict | None = None):
        assert run_date == RUN_DATE
        if captured_context is not None:
            captured_context.update(deepcopy(packet))
        return deepcopy(merged_rows)

    monkeypatch.setattr(pipeline_v2, "load_screener_seed_domain_rows", fake_load_seed)

    # Path 1: fresh capture
    with caplog.at_level(logging.WARNING):
        out_capture = asyncio.run(pipeline_v2.node_load_inputs({"run_date": RUN_DATE}))
    assert out_capture["screener_seed_drop_audit"]["status"] == "balanced"
    assert out_capture["screener_seed_drop_audit"]["dropped_no_stock_id_count"] == 2
    assert out_capture["screener_seed_drop_audit"]["dropped_no_stock_id_symbols"] == ["7777", "7778"]
    assert any("screener seed dropped symbols without stock_id: count=2" in rec.message for rec in caplog.records)

    # Path 2: async replay from captured packet
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        out_replay = asyncio.run(
            pipeline_v2.node_load_inputs({
                "run_date": RUN_DATE,
                "screener_run_id": RUN_ID,
                "pipeline_screener_seed_context": deepcopy(packet),
            })
        )
    assert out_replay["screener_seed_drop_audit"] == out_capture["screener_seed_drop_audit"]
    assert out_replay["screener_recs"] == out_capture["screener_recs"]


def test_node_load_inputs_capture_failure_and_audit_exception_never_alter_screener_recs(monkeypatch, caplog):
    """Design §5.2: capture failure -> unavailable; audit exception -> audit_failed; screener_recs unchanged."""
    ops_seed_rows, daily_rows, stock_rows = _fixture_inputs()
    expected_merged = merge_svc.merge_screener_seed_domains(
        ops_seed_rows=ops_seed_rows, daily_rows=daily_rows, stock_rows=stock_rows, run_date=RUN_DATE,
    )

    # 1) capture_screener_seed_context raises -> shadow_failure -> audit status=unavailable, recs intact.
    monkeypatch.setattr(shadow_svc, "client_for_domain", lambda _domain: object())
    monkeypatch.setattr(shadow_svc, "_ops_seed_rows", lambda _reader, _run_date: deepcopy(ops_seed_rows))
    monkeypatch.setattr(shadow_svc, "_core_rows", lambda _reader, _run_date, _symbols: (deepcopy(daily_rows), deepcopy(stock_rows)))
    monkeypatch.setattr(
        shadow_svc,
        "capture_screener_seed_context",
        lambda **kwargs: (_ for _ in ()).throw(RuntimeError("capture_boom")),
    )
    monkeypatch.setattr(pipeline_v2, "load_screener_seed_domain_rows", shadow_svc.load_screener_seed_domain_rows)

    with caplog.at_level(logging.WARNING):
        out_unavail = asyncio.run(pipeline_v2.node_load_inputs({"run_date": RUN_DATE}))
    assert out_unavail["screener_recs"] == expected_merged
    assert out_unavail["screener_seed_drop_audit"] == {
        "schema_version": audit_svc.SCHEMA,
        "status": "unavailable",
        "reason": "screener_seed_context_not_captured",
    }
    assert any("screener seed drop audit degraded: status=unavailable" in rec.message for rec in caplog.records)
    assert not any("dropped symbols without stock_id" in rec.message for rec in caplog.records)

    # 2) audit_seed_drops raises -> status=audit_failed, screener_recs unchanged.
    packet = merge_svc.capture_screener_seed_context(
        run_date=RUN_DATE,
        ops_seed_rows=ops_seed_rows,
        daily_rows=daily_rows,
        stock_rows=stock_rows,
        merged_rows=expected_merged,
        read_started_at=datetime.now(timezone.utc).isoformat(),
    )
    monkeypatch.setattr(
        audit_svc,
        "audit_seed_drops",
        lambda **kwargs: (_ for _ in ()).throw(KeyError("audit_boom")),
    )
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        out_failed = asyncio.run(
            pipeline_v2.node_load_inputs({
                "run_date": RUN_DATE,
                "screener_run_id": RUN_ID,
                "pipeline_screener_seed_context": packet,
            })
        )
    assert out_failed["screener_recs"] == expected_merged
    assert out_failed["screener_seed_drop_audit"] == {
        "schema_version": audit_svc.SCHEMA,
        "status": "audit_failed",
        "error": "KeyError",
    }
    assert any("screener seed drop audit degraded: status=audit_failed" in rec.message for rec in caplog.records)
    assert not any("dropped symbols without stock_id" in rec.message for rec in caplog.records)


def test_emit_subtask_callbacks_appends_seed_drop_summary_without_changing_status(monkeypatch):
    """Design §5.2: ml-predict summary carries seed_dropped_no_stock_id=N; subtask status unchanged."""
    payloads = []

    async def fake_callback(payload, client=None):
        payloads.append(payload)

    monkeypatch.setattr(pipeline_router, "_callback_worker", fake_callback)

    base_metrics = {
        "predictions_written": 16,
        "prediction_symbols": 2,
        "prediction_seed_symbols": 2,
        "prediction_symbol_closure_passed": True,
        "prediction_output_models": 8,
        "incomplete_active_model_symbols": 0,
        "recommendations_updated": 2,
        "sell_marked_non_buy": 0,
        "recommendation_seed_rows": 2,
    }

    # Case 1: balanced audit with 2 dropped symbols -> status stays success, summary includes seed_dropped_no_stock_id=2.
    asyncio.run(
        pipeline_router._emit_subtask_callbacks(
            "pipeline-v2-test",
            {
                "metrics": {
                    **base_metrics,
                    "screener_seed_drop_audit": {
                        "schema_version": audit_svc.SCHEMA,
                        "status": "balanced",
                        "dropped_no_stock_id_count": 2,
                        "dropped_no_stock_id_symbols": ["7777", "7778"],
                    },
                }
            },
            "success",
            None,
            1000,
            run_date=RUN_DATE,
        )
    )
    ml_balanced = [p for p in payloads if p["task"] == "ml-predict"][0]
    assert ml_balanced["status"] == "success"
    assert "seed_dropped_no_stock_id=2" in ml_balanced["summary"]
    assert "seed_drop_audit=" not in ml_balanced["summary"]

    # Case 2: non-balanced audit -> also appends seed_drop_audit=<status>, status still unchanged.
    payloads.clear()
    asyncio.run(
        pipeline_router._emit_subtask_callbacks(
            "pipeline-v2-test",
            {
                "metrics": {
                    **base_metrics,
                    "screener_seed_drop_audit": {
                        "schema_version": audit_svc.SCHEMA,
                        "status": "unbalanced",
                        "dropped_no_stock_id_count": 1,
                    },
                }
            },
            "success",
            None,
            1000,
            run_date=RUN_DATE,
        )
    )
    ml_unbal = [p for p in payloads if p["task"] == "ml-predict"][0]
    assert ml_unbal["status"] == "success"
    assert "seed_dropped_no_stock_id=1" in ml_unbal["summary"]
    assert "seed_drop_audit=unbalanced" in ml_unbal["summary"]

    # Case 3: no-prediction branch (prediction_symbols=0) also appends seed_dropped_no_stock_id + status suffix.
    payloads.clear()
    asyncio.run(
        pipeline_router._emit_subtask_callbacks(
            "pipeline-v2-test",
            {
                "metrics": {
                    **base_metrics,
                    "predictions_written": 0,
                    "prediction_symbols": 0,
                    "screener_seed_drop_audit": {
                        "schema_version": audit_svc.SCHEMA,
                        "status": "unavailable",
                        "dropped_no_stock_id_count": 0,
                    },
                }
            },
            "error",
            None,
            1000,
            run_date=RUN_DATE,
        )
    )
    ml_zero = [p for p in payloads if p["task"] == "ml-predict"][0]
    assert ml_zero["summary"] == "run_id=pipeline-v2-test predictions=0 seed_dropped_no_stock_id=0 seed_drop_audit=unavailable"


def test_all_dropped_logs_before_error_and_l1_no_new_entries_propagates_audit(monkeypatch, caplog):
    """Design §3.2 & §4: all-dropped logs audit before screener_recs_missing; l1_no_new_entries preserves audit."""
    from services import l1_no_new_entries

    ops_seed_rows = [_seed("7777", 1)]
    packet = merge_svc.capture_screener_seed_context(
        run_date=RUN_DATE,
        ops_seed_rows=ops_seed_rows,
        daily_rows=[],
        stock_rows=[],
        merged_rows=[],
        read_started_at=datetime.now(timezone.utc).isoformat(),
    )

    # 1) All dropped without l1_no_new_entries evidence -> logs warning BEFORE raising screener_recs_missing.
    monkeypatch.setattr(l1_no_new_entries, "load_l1_no_new_entries", lambda *, run_date: None)
    with caplog.at_level(logging.WARNING):
        with pytest.raises(RuntimeError, match="screener_recs_missing"):
            asyncio.run(
                pipeline_v2.node_load_inputs({
                    "run_date": RUN_DATE,
                    "screener_run_id": RUN_ID,
                    "pipeline_screener_seed_context": deepcopy(packet),
                })
            )
    assert any("count=1 symbols=['7777'] status=balanced" in rec.message for rec in caplog.records)

    # 2) Empty seed with l1_no_new_entries evidence -> node_load_inputs & _l1_no_new_entries_result carry audit.
    empty_packet = merge_svc.capture_screener_seed_context(
        run_date=RUN_DATE,
        ops_seed_rows=[],
        daily_rows=[],
        stock_rows=[],
        merged_rows=[],
        read_started_at=datetime.now(timezone.utc).isoformat(),
    )
    evidence = {"l1_empty_reason": "bear_scope_zero_match", "regime_family": "bear", "screener_run_id": RUN_ID}
    monkeypatch.setattr(l1_no_new_entries, "load_l1_no_new_entries", lambda *, run_date: evidence)
    out = asyncio.run(
        pipeline_v2.node_load_inputs({
            "run_date": RUN_DATE,
            "pipeline_screener_seed_context": empty_packet,
        })
    )
    assert out["screener_seed_drop_audit"]["status"] == "balanced"
    assert out["screener_seed_drop_audit"]["seed_rows"] == 0
    terminal = pipeline_v2._l1_no_new_entries_result(
        {**out, "errors": [], "metrics": {}},
        run_date=RUN_DATE,
        elapsed=1.2,
    )
    assert terminal["metrics"]["screener_seed_drop_audit"] == out["screener_seed_drop_audit"]


def test_node_write_d1_propagates_screener_seed_drop_audit_in_metrics(monkeypatch):
    """CR 必修 2: node_write_d1 must wire state['screener_seed_drop_audit'] into returned metrics."""
    seeds = [{"symbol": "2330", "id": 1}, {"symbol": "2317", "id": 2}]
    predictions = {
        s["symbol"]: {
            "rank_scores": {"LightGBM": 0.3},
            "core_family_evidence": {"formal_model_contract_passed": True},
        }
        for s in seeds
    }
    expected_audit = {
        "schema_version": audit_svc.SCHEMA,
        "status": "balanced",
        "seed_rows": 3,
        "merged_rows": 2,
        "dropped_no_stock_id_count": 1,
        "dropped_no_stock_id_symbols": ["7777"],
    }
    state = {
        "run_date": RUN_DATE,
        "active_stocks": deepcopy(seeds),
        "screener_recs": seeds,
        "predictions": predictions,
        "final_recommendations": deepcopy(seeds),
        "active8_action_authority": {},
        "screener_seed_drop_audit": deepcopy(expected_audit),
    }
    for name, value in (
        ("prune_predictions_outside_universe", 0),
        ("write_predictions_to_d1", 2),
        ("write_layer3_formal_gate_audit", 2),
        ("update_recommendations_in_d1", 2),
        ("delete_filtered_recommendations", 0),
        ("re_rank_recommendations", 0),
    ):
        monkeypatch.setattr(pipeline_v2, name, lambda *a, _v=value, **kw: _v)
    monkeypatch.setattr(pipeline_v2, "assert_canonical_window_open", lambda *a, **kw: None)

    result = asyncio.run(pipeline_v2.node_write_d1(state))
    assert result["metrics"]["screener_seed_drop_audit"] == expected_audit
