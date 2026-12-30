from __future__ import annotations

import asyncio
from copy import deepcopy
import json
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.allocator_ev_fusion import materialize_allocator_ev_fusion  # noqa: E402
from services.evidence_contracts import (  # noqa: E402
    ALLOCATOR_EV_ARTIFACT_CONTRACT_VERSION,
    ALLOCATOR_EV_FEATURE_SEMANTIC_VERSION,
    LABEL_SCHEMA_VERSION,
)
from services.fusion_market_context import (  # noqa: E402
    MARKET_CONTEXT_FEATURE_NAMES,
    build_runtime_market_context,
    context_for_market_segment,
    load_pit_market_contexts,
    market_context_feature_values,
    merge_market_context,
    normalize_market_context,
    serialize_pit_market_contexts,
)


def test_runtime_defaults_do_not_masquerade_as_market_evidence():
    context = build_runtime_market_context(
        signal_date="2026-07-22",
        market_env={
            "risk_score": 50.0,
            "twii_return_5d": 0.0,
            "history": {"2026-07-23": {"market_return_5d": 0.20, "risk_score": 90.0}},
        },
        regime_label="bear_market",
        regime_surface={"bear_market": 0.7, "volatile": 0.2, "sideways": 0.1},
        market_segment="LISTED",
    )

    assert context["market_context_available"] is False
    assert context["regime_surface_available"] is True
    assert context["regime_bucket"] == "bear"


def test_runtime_context_uses_exact_signal_date_history_and_interactions():
    context = build_runtime_market_context(
        signal_date="2026-07-22",
        market_env={
            "history": {
                "2026-07-22": {
                    "market_return_5d": -0.08,
                    "market_bias_20d": -0.05,
                    "risk_score": 82,
                    "advance_ratio": 0.22,
                }
            }
        },
        regime_label="volatile",
        regime_surface={"bear_market": 0.35, "volatile": 0.55, "sideways": 0.10},
        market_segment="LISTED",
    )
    row = {"prediction_date": "2026-07-22", "market_regime_context": context}
    values = market_context_feature_values(row, l4_value=0.02)

    assert context["market_context_available"] is True
    assert values["regime_defensive_probability"] == pytest.approx(0.90)
    assert values["l4_defensive_regime_interaction"] == pytest.approx(0.018)
    assert values["market_breadth_balance"] == pytest.approx(-0.56)


def test_historical_loader_uses_only_rows_at_or_before_signal_date():
    def query(sql: str, _params: list):
        if "canonical_market_index_daily" in sql:
            rows = []
            for symbol, base in (("TWII", 100.0), ("TWOII", 50.0)):
                for idx, day in enumerate(("2026-07-15", "2026-07-16", "2026-07-17", "2026-07-20", "2026-07-21", "2026-07-22")):
                    rows.append({
                        "symbol": symbol,
                        "date": day,
                        "close": base + idx,
                        "source": "finlab.market_index",
                        "as_of_date": "2026-07-23",
                    })
            rows.append({
                "symbol": "TWII",
                "date": "2026-07-23",
                "close": 999.0,
                "source": "finlab.market_index",
                "as_of_date": "2026-07-23",
            })
            return rows
        if "FROM market_risk" in sql:
            return [{"date": "2026-07-22", "risk_score": 70, "twii_bias": -3.0, "twii_vol20": 0.24}]
        if "FROM market_breadth" in sql:
            return [{"date": "2026-07-22", "advance_ratio": 0.30, "bull_alignment_pct": 0.35}]
        raise AssertionError(sql)

    contexts = load_pit_market_contexts(query, ["2026-07-22"])
    listed = context_for_market_segment(
        contexts,
        signal_date="2026-07-22",
        market_segment="LISTED",
    )
    otc = context_for_market_segment(
        contexts,
        signal_date="2026-07-22",
        market_segment="OTC",
    )

    assert listed is not None and otc is not None
    assert listed["point_in_time"] is True
    assert listed["source_date"] == "2026-07-22"
    assert listed["market_return_5d"] == pytest.approx(0.05)
    assert listed["market_bias_20d"] == pytest.approx(-0.03)
    assert listed["source_lineage"]["future_rows_used"] is False
    assert otc["market_return_5d"] == pytest.approx(0.10)


def _d1_fixture_1214_1224() -> dict:
    fixture_path = Path(__file__).resolve().parent / "fixtures" / "fusion_market_context_20261214_20261224.json"
    return json.loads(fixture_path.read_text(encoding="utf-8"))


def _fixture_query_fns(fixture: dict):
    def market_query(sql: str, params: list):
        start, end = str(params[0])[:10], str(params[1])[:10]
        if "canonical_market_index_daily" in sql:
            return [
                dict(row)
                for row in fixture["canonical_market_index_daily"]
                if start <= row["date"] <= end
            ]
        if "FROM market_breadth" in sql:
            return [
                dict(row)
                for row in fixture["market_breadth"]
                if start <= row["date"] <= end
            ]
        raise AssertionError(f"Unexpected market SQL: {sql}")

    def core_query(sql: str, params: list):
        start, end = str(params[0])[:10], str(params[1])[:10]
        if "FROM market_risk" in sql:
            return [
                dict(row)
                for row in fixture["market_risk"]
                if start <= row["date"] <= end
            ]
        raise AssertionError(f"Unexpected core SQL: {sql}")

    return market_query, core_query


def _fusion_artifact_with_market_features() -> dict:
    return {
        "schema_version": "allocator-ev-fusion-artifact-v14",
        "artifact_contract_version": ALLOCATOR_EV_ARTIFACT_CONTRACT_VERSION,
        "feature_semantic_version": ALLOCATOR_EV_FEATURE_SEMANTIC_VERSION,
        "label_schema_version": LABEL_SCHEMA_VERSION,
        "expected_return_owner": "allocator_ev_fusion",
        "promotion_state": "production_primary",
        "promotion_tier": "primary",
        "primary_expected_return_allowed": True,
        "validation_packet": {"decision": "PASS", "failed_gates": []},
        "resolver_method": "day_t_causal_l4_residual_overlay",
        "model_version": "allocator-ev-fusion-residual-v14-card876-test",
        "feature_snapshot_version": "allocator-ev-fusion-feature-snapshot-v14-day-t-causal",
        "expected_return_semantic": "l4_base_expected_return_plus_validated_residual_adjustment",
        "base_expected_return_owner": "l4_alpha_ev",
        "trained_until": "2026-12-01",
        "horizon_days": 5,
        "cost_model_bps": 18.0,
        "output_is_net_of_costs": True,
        "policy_value_head_count": 1,
        "policy_value_heads": ["residual_adjustment_model"],
        "residual_adjustment_model": {
            "status": "fitted",
            "decision": "PASS",
            "intercept": 0.002,
            "coefficients": {
                "l4_expected_return": 0.1,
                "market_return_5d": 0.05,
                "market_bias_20d": 0.04,
                "market_risk_score_norm": -0.02,
                "market_breadth_balance": 0.03,
            },
        },
        "residual_output_clip": {"min": -0.08, "max": 0.08},
    }


def test_serving_and_training_market_features_match_on_2026_12_14_to_2026_12_24_d1_fixture():
    fixture = _d1_fixture_1214_1224()
    market_query, core_query = _fixture_query_fns(fixture)
    signal_dates = fixture["signal_dates"]
    assert signal_dates[0] == "2026-12-14" and signal_dates[-1] == "2026-12-24"

    training_contexts = load_pit_market_contexts(
        market_query,
        signal_dates,
        core_query_fn=core_query,
    )
    risk_by_date = {row["date"]: float(row["risk_score"]) for row in fixture["market_risk"]}
    breadth_by_date = {row["date"]: row for row in fixture["market_breadth"]}
    regime_surface = {"bull": 0.15, "bear": 0.35, "volatile": 0.25, "sideways": 0.25}

    for day in signal_dates:
        daily_pit = serialize_pit_market_contexts(
            load_pit_market_contexts(market_query, [day], core_query_fn=core_query)
        )
        for segment in ("LISTED", "OTC"):
            # Training path (same as walk_forward + active8_oof_cohort_materializer)
            train_recorded = normalize_market_context(
                {
                    "source_date": day,
                    "source": "recorded_alpha_context_regime_surface",
                    "market_segment": segment,
                    "regime_surface": regime_surface,
                    "reconstruction": "recorded_native_surface",
                },
                signal_date=day,
            )
            train_reconstructed = context_for_market_segment(
                training_contexts,
                signal_date=day,
                market_segment=segment,
            )
            train_context = merge_market_context(
                train_recorded,
                train_reconstructed,
                signal_date=day,
            )
            train_features = market_context_feature_values(
                {"prediction_date": day, "market_regime_context": train_context},
                l4_value=0.015,
            )

            # Serving path (global_market_history lacks risk_score & bull_alignment_pct; D1 PIT takes precedence)
            serving_context = build_runtime_market_context(
                signal_date=day,
                market_env={
                    "history": {
                        day: {
                            "market_return_5d": 0.99,
                            "market_bias_20d": 0.99,
                            "advance_ratio": 0.99,
                        }
                    },
                    "fusion_market_context_pit": daily_pit,
                },
                regime_label="bear",
                regime_surface=regime_surface,
                market_segment=segment,
            )
            serving_features = market_context_feature_values(
                {"prediction_date": day, "market_regime_context": serving_context},
                l4_value=0.015,
            )

            assert serving_context["reconstruction"] == "runtime_pit_d1"
            assert serving_context["source_lineage"]["risk_source_date"] == day
            assert serving_context["risk_score"] == pytest.approx(risk_by_date[day])
            assert serving_context["bull_alignment_pct"] == pytest.approx(
                breadth_by_date[day]["bull_alignment_pct"] / 100.0
            )
            assert set(serving_features) == set(MARKET_CONTEXT_FEATURE_NAMES)
            assert set(train_features) == set(MARKET_CONTEXT_FEATURE_NAMES)
            for feature_name in MARKET_CONTEXT_FEATURE_NAMES:
                assert serving_features[feature_name] == pytest.approx(
                    train_features[feature_name],
                    abs=1e-12,
                ), f"Mismatch on {day} {segment} {feature_name}"


def test_missing_same_day_market_risk_rejects_fusion_artifact_without_fallback_to_prior_day():
    fixture = _d1_fixture_1214_1224()
    fixture_no_1224_risk = {
        **fixture,
        "market_risk": [row for row in fixture["market_risk"] if row["date"] != "2026-12-24"],
    }
    market_query, core_query = _fixture_query_fns(fixture_no_1224_risk)
    pit = load_pit_market_contexts(market_query, ["2026-12-24"], core_query_fn=core_query)
    serving_context = build_runtime_market_context(
        signal_date="2026-12-24",
        market_env={
            "history": {"2026-12-23": {"risk_score": 36.0}},
            "fusion_market_context_pit": serialize_pit_market_contexts(pit),
        },
        regime_label="sideways",
        regime_surface={"sideways": 1.0},
        market_segment="LISTED",
    )

    assert serving_context["risk_score"] is None
    assert serving_context["source_lineage"]["risk_source_date"] is None
    assert serving_context["reconstruction"] == "runtime_pit_d1"

    row = {"prediction_date": "2026-12-24", "market_regime_context": serving_context}
    features = market_context_feature_values(row, l4_value=0.01)
    assert features.get("market_risk_score_norm") is None

    payload = materialize_allocator_ev_fusion(
        row,
        l4_value=0.01,
        l4_source="l4_alpha_ev:test",
        l4_payload={"status": "loaded"},
        market_heat_expected_return=0.002,
        policy={"allocatorEvFusion": _fusion_artifact_with_market_features()},
    )
    assert payload is not None
    assert payload["status"] == "rejected"
    assert "feature_missing:market_risk_score_norm" in payload["blockers"]


@pytest.mark.parametrize(
    "drop_field,expected_feature",
    [
        ("market_return_5d", "market_return_5d"),
        ("market_bias_20d", "market_bias_20d"),
        ("risk_score", "market_risk_score_norm"),
        ("advance_ratio", "market_breadth_balance"),
    ],
)
def test_missing_continuous_market_context_fields_never_default_to_zero(drop_field, expected_feature):
    context = {
        "schema_version": "fusion-market-context-pit-v1",
        "signal_date": "2026-12-24",
        "source_date": "2026-12-24",
        "source": "test",
        "market_segment": "LISTED",
        "market_return_5d": 0.01,
        "market_bias_20d": -0.02,
        "risk_score": 33.0,
        "advance_ratio": 0.60,
        "regime_surface": {"bull": 0.6, "sideways": 0.4},
    }
    context[drop_field] = None
    row = {"prediction_date": "2026-12-24", "market_regime_context": context}
    features = market_context_feature_values(row, l4_value=0.01)
    assert features.get(expected_feature) is None

    payload = materialize_allocator_ev_fusion(
        row,
        l4_value=0.01,
        l4_source="l4_alpha_ev:test",
        l4_payload={"status": "loaded"},
        market_heat_expected_return=0.002,
        policy={"allocatorEvFusion": _fusion_artifact_with_market_features()},
    )
    assert payload is not None
    assert payload["status"] == "rejected"
    assert f"feature_missing:{expected_feature}" in payload["blockers"]


def test_genuine_zero_risk_score_is_preserved_and_not_blocked():
    fixture = _d1_fixture_1214_1224()
    fixture_zero_risk = {
        **fixture,
        "market_risk": [
            {**row, "risk_score": 0} if row["date"] == "2026-12-24" else row
            for row in fixture["market_risk"]
        ],
    }
    market_query, core_query = _fixture_query_fns(fixture_zero_risk)
    pit = load_pit_market_contexts(market_query, ["2026-12-24"], core_query_fn=core_query)
    serving_context = build_runtime_market_context(
        signal_date="2026-12-24",
        market_env={"fusion_market_context_pit": serialize_pit_market_contexts(pit)},
        regime_label="bull",
        regime_surface={"bull": 1.0},
        market_segment="LISTED",
    )

    assert serving_context["risk_score"] == 0.0
    assert serving_context["source_lineage"]["risk_source_date"] == "2026-12-24"
    row = {"prediction_date": "2026-12-24", "market_regime_context": serving_context}
    features = market_context_feature_values(row, l4_value=0.01)
    assert features["market_risk_score_norm"] == 0.0

    payload = materialize_allocator_ev_fusion(
        row,
        l4_value=0.01,
        l4_source="l4_alpha_ev:test",
        l4_payload={"status": "loaded"},
        market_heat_expected_return=0.002,
        policy={"allocatorEvFusion": _fusion_artifact_with_market_features()},
    )
    assert payload is not None
    assert payload["status"] == "loaded"
    assert payload["blockers"] == []
    assert payload["feature_values"]["market_risk_score_norm"] == 0.0


def test_pit_market_context_sql_queries_use_index_search_without_scan():
    repo_root = Path(__file__).resolve().parents[2]
    core_con = sqlite3.connect(":memory:")
    core_con.executescript((repo_root / "worker/domain-schemas/core.sql").read_text(encoding="utf-8"))
    market_con = sqlite3.connect(":memory:")
    market_con.executescript((repo_root / "worker/domain-schemas/market.sql").read_text(encoding="utf-8"))

    executed: list[tuple[str, str, list]] = []

    def market_query(sql: str, params: list):
        executed.append(("market", sql, list(params)))
        return []

    def core_query(sql: str, params: list):
        executed.append(("core", sql, list(params)))
        return []

    load_pit_market_contexts(market_query, ["2026-12-24"], core_query_fn=core_query)
    assert len(executed) == 3

    for domain, sql, params in executed:
        con = market_con if domain == "market" else core_con
        plan = [row[3] for row in con.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()]
        assert any("SEARCH" in step and "USING INDEX" in step for step in plan), (domain, sql, plan)
        assert all("SCAN" not in step for step in plan), (domain, sql, plan)


def test_node_recommend_loads_pit_market_context_once_handles_d1_exception_and_keeps_l4_decision_identical(
    monkeypatch,
    caplog,
):
    import graphs.daily_pipeline_v2 as graph
    from hmm_test_support import certified_contract as _hmm_contract
    from services import (
        l4_distribution_context,
        l4_opb_arm_replay,
        l4_risk_history,
        paired_nav_collection,
        paired_nav_execution_environment,
        recommendation_service,
        recommendation_source_context,
        trading_config_loader,
    )
    from services.l4_opb_selection import POLICY_SCHEMA as POLICY_V2
    from test_l4_distribution_runtime import IDENTITY, fixture as dist_fixture

    fixture = _d1_fixture_1214_1224()
    day = "2026-12-24"
    base_rows, base_policy = dist_fixture()[:2]
    # Give every candidate stock a distinct segment to exercise LISTED + OTC in one run.
    for idx, row in enumerate(base_rows):
        row["date"] = day
        row["market_segment"] = "OTC" if idx % 2 == 1 else "LISTED"
        row["market"] = "TPEx" if idx % 2 == 1 else "TWSE"
        row.setdefault("stock_id", idx + 1)
        row.setdefault("name", f"Stock-{row['symbol']}")
        row.setdefault("current_price", 100.0 + idx)
        row.setdefault("score", 65.0 + idx)
        row["score_components"] = {
            "version": "score_v2",
            "semanticVersion": "score-v2-active8-components-v3",
            "finalScore": 65.0 + idx,
            "components": {
                "mlEdge": 15.0,
                "fundamentalQuality": 16.0,
                "chipFlow": 17.0,
                "technicalStructure": 17.0 + idx,
            },
        }

    base_payloads = [
        {
            "symbol": row["symbol"],
            "stock_id": row.get("stock_id", idx + 1),
            "market": row["market"],
            "market_segment": row["market_segment"],
            "sector": row.get("sector") or "Semiconductor",
            "prices": [
                {"date": d, "open": 100.0 + k * 0.4 + idx, "high": 101.0 + k * 0.4 + idx, "low": 99.0 + k * 0.4 + idx, "close": 100.5 + k * 0.4 + idx + ((k + idx) % 3) * 0.3, "adj_close": 100.5 + k * 0.4 + idx + ((k + idx) % 3) * 0.3, "volume": 1_000_000}
                for k, d in enumerate(r["date"] for r in fixture["market_risk"])
            ],
            "market_env": {
                "history": {
                    day: {
                        "market_return_5d": 0.01,
                        "market_bias_20d": -0.01,
                        "advance_ratio": 0.55,
                    }
                }
            },
        }
        for idx, row in enumerate(base_rows)
    ]

    def _run_once(*, d1_fail: bool):
        market_query, core_query = _fixture_query_fns(fixture)
        query_calls: list[str] = []

        def tracked_market(sql: str, params: list):
            query_calls.append(f"market:{sql.strip().splitlines()[0]}")
            if d1_fail:
                raise TimeoutError("simulated D1 timeout")
            return market_query(sql, params)

        def tracked_core(sql: str, params: list):
            query_calls.append(f"core:{sql.strip().splitlines()[0]}")
            if d1_fail:
                raise TimeoutError("simulated D1 timeout")
            return core_query(sql, params)

        policy = deepcopy(base_policy)
        policy["runtime"].update(signal_date=day)
        policy["runtime"]["account"].update(signal_date=day, available_cash=850000, holdings=[])
        for pred in policy["runtime"]["predictions"].values():
            pred["signal"] = "BUY"
            pred["confidence"] = 0.75
            models = list(pred["rank_scores"])
            pred["model_predictions"] = {m: {"signal": "BUY", "confidence": 0.75} for m in models}
            pred["models"] = {m: {"signal": "BUY", "confidence": 0.75} for m in models}
            ev2 = pred.setdefault("ensemble_v2", {})
            ev2["signal"] = "BUY"
            ev2.setdefault("confidence", 0.75)
            ev2.setdefault("avg_rank", 0.75)
            ev2["contributing_models"] = models
            ev2["weights"] = {m: 1.0 / len(models) for m in models}
        manifest = {
            "schema_version": graph.PIPELINE_MODAL_SERVING_MANIFEST_SCHEMA,
            "active8_ensemble": deepcopy(IDENTITY),
            "active8_action_authority": {
                **deepcopy(IDENTITY),
                "schema_version": graph.ACTIVE8_ACTION_AUTHORITY_SCHEMA,
                "mode": graph.ACTIVE8_ACTION_MODE_PRODUCTION,
                "buy_authorized": True,
                "production_effect": True,
            },
        }
        state = {
            "run_date": day,
            "producer_run_id": "test-card-876-node-recommend",
            "decision_universe_frozen_at": f"{day}T10:00:00Z",
            "screener_recs": deepcopy(base_rows),
            "predictions": deepcopy(policy["runtime"]["predictions"]),
            "payloads": deepcopy(base_payloads),
            "pipeline_modal_serving_context": {
                "schema_version": "pipeline-modal-serving-context-v1",
                "serving_manifest": manifest,
                "serving_manifest_digest": graph._pipeline_modal_canonical_digest(manifest),
            },
        }
        config = {
            "ranking": {"enabled": True},
            "fees": {"commission": 0.001425, "tax": 0.003},
            "l4Distribution": {
                "policy_schema": POLICY_V2,
                "scope": "paper",
                "artifact": deepcopy(policy["artifact"]),
                "constraints": {
                    "risk_aversion": 2.0,
                    "alpha_strength": 1.0,
                    "turnover_penalty": 0.0,
                    "l2_penalty": 0.0,
                    "return_history_lookback_sessions": 252,
                    "cost_objective": "entry_round_trip_v1",
                },
            },
        }
        monkeypatch.setattr(graph, "kv_client", SimpleNamespace(get_json=lambda key, **kw: 1.0 if key == "ml:persona_score_weight" else {}))
        monkeypatch.setattr(
            graph,
            "_resolve_runtime_regime_contract",
            lambda *a, **kw: _hmm_contract(day, alpha_regime="bull", regime_surface={"bull": 0.8, "sideways": 0.2}),
        )
        monkeypatch.setattr(
            trading_config_loader,
            "load_merged_trading_config_with_contract",
            lambda: SimpleNamespace(config=deepcopy(config), contract=SimpleNamespace(degraded=False, malformed=False)),
        )
        monkeypatch.setattr(
            recommendation_source_context,
            "capture_recommendation_sources",
            lambda **kw: {
                "formal": {
                    "pit_sector_alpha_by_symbol": {},
                    "sector_load_error": None,
                    "fundamental_quality_by_symbol": {},
                }
            },
        )
        monkeypatch.setattr(graph, "apply_core_family_evidence", lambda rows, *a, **kw: rows)
        monkeypatch.setattr(graph, "MARKET_D1_CLIENT", SimpleNamespace(query=tracked_market))
        monkeypatch.setattr(graph, "CORE_D1_CLIENT", SimpleNamespace(query=tracked_core))
        monkeypatch.setattr(graph, "LEARNING_D1_CLIENT", SimpleNamespace(query=lambda *a, **kw: [], batch_execute=lambda *a, **kw: None))
        monkeypatch.setattr(graph, "PAPER_D1_CLIENT", SimpleNamespace(query=lambda *a, **kw: [], batch_execute=lambda *a, **kw: None))
        monkeypatch.setattr(l4_opb_arm_replay, "refresh_before_plan", lambda *a, **kw: {"status": "skipped"})
        monkeypatch.setattr(l4_distribution_context, "prepare_runtime_policy", lambda **kw: {**deepcopy(policy), "_account_rewards": []})
        monkeypatch.setattr(
            l4_risk_history,
            "load_canonical_risk_payloads",
            lambda **kw: [
                {
                    **deepcopy(p),
                    "source": "market.canonical_market_daily.adj_close",
                    "as_of_date": day,
                    "role": "canonical_risk_only",
                    "legacy_price_fallback": False,
                }
                for p in kw["payloads"]
            ],
        )
        monkeypatch.setattr(paired_nav_execution_environment, "capture_pipeline_execution_environment", lambda **kw: {})

        def _alloc(**kw):
            out = recommendation_service.apply_sparse_tangent_allocation(
                kw["recommendations"],
                ranking_config=kw["ranking_config"],
                ensemble_v2_cfg=kw["ensemble_v2_cfg"],
                regime_label=kw["regime_label"],
                regime_surface=kw["regime_surface"],
                alpha_policy=kw["alpha_policy"],
                return_history=kw["return_history"],
                opb_reward_ledger=kw["opb_reward_ledger"],
            )
            return out, {"status": "allocation_context_frozen", "snapshot_id": "a" * 64}

        monkeypatch.setattr(paired_nav_collection, "run_and_capture_allocation", _alloc)
        result = asyncio.run(graph.node_recommend(state))
        return result, query_calls

    ok_out, ok_calls = _run_once(d1_fail=False)
    # Exactly 1 round (3 SQL queries total), NOT per-stock!
    assert len(base_rows) >= 2
    assert len(ok_calls) == 3

    with caplog.at_level("WARNING"):
        fail_out, fail_calls = _run_once(d1_fail=True)
    assert len(fail_calls) == 1  # Failed on first query; no second retry round
    assert any("fusion_market_context_pit D1 load failed" in rec.message for rec in caplog.records)

    # Current L4 decision, E-hat, scores, and ranking are bit-for-bit identical!
    assert json.dumps(ok_out["l4_pending_plan"], sort_keys=True) == json.dumps(
        fail_out["l4_pending_plan"], sort_keys=True
    )
    ok_decision_rows = [
        (r["symbol"], r.get("score"), r.get("promotion_expected_return"), r.get("promotion_expected_return_source"))
        for r in ok_out["final_recommendations"]
    ]
    fail_decision_rows = [
        (r["symbol"], r.get("score"), r.get("promotion_expected_return"), r.get("promotion_expected_return_source"))
        for r in fail_out["final_recommendations"]
    ]
    assert len(ok_out["final_recommendations"]) == len(base_rows)
    assert len(fail_out["final_recommendations"]) == len(base_rows)
    assert ok_decision_rows == fail_decision_rows

    # Only market_regime_context differs: D1 run has exact 2026-12-24 risk_score & bull_alignment_pct;
    # D1 failure run marks all continuous fields missing while keeping HMM regime_surface & point_in_time=True.
    for row in ok_out["final_recommendations"]:
        ctx = row["market_regime_context"]
        assert ctx["risk_score"] == 33.0
        assert ctx["bull_alignment_pct"] == pytest.approx(0.0887)
        assert ctx["reconstruction"] == "runtime_pit_d1"
        assert ctx["source_lineage"]["risk_source_date"] == day
        assert ctx["regime_surface"]["bull"] == pytest.approx(0.8)
    for row in fail_out["final_recommendations"]:
        ctx = row["market_regime_context"]
        assert ctx["risk_score"] is None
        assert ctx["market_return_5d"] is None
        assert ctx["market_bias_20d"] is None
        assert ctx["advance_ratio"] is None
        assert ctx["bull_alignment_pct"] is None
        assert ctx["market_context_available"] is False
        assert ctx["point_in_time"] is True
        assert ctx["regime_surface"]["bull"] == pytest.approx(0.8)
        assert ctx["source_lineage"]["risk_source_date"] is None
