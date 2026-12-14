"""Card #657 PR-1 tests: P1-1 seal_l2_inputs zero download, P1-2 single KV adaptive probe, P1-3 measured_phase, P1-4 peer lag."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import sys
import types

import pytest


def test_p1_1_and_p1_3_seal_l2_inputs_single_encode_zero_download_and_measured_phase(monkeypatch, caplog):
    from graphs import daily_pipeline_v2 as graph
    from services import pipeline_input_events as pie
    from services import pipeline_progress as progress

    uploads: list[tuple[str, bytes]] = []
    download_calls: list[str] = []

    class FakeBlob:
        def __init__(self, bucket_name: str, key: str):
            self._bucket_name = bucket_name
            self.name = key

        def upload_from_string(self, data, content_type=None, if_generation_match=None):
            raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
            uploads.append((self.name, raw))

        def download_as_bytes(self):
            download_calls.append(self.name)
            raise AssertionError("seal_l2_inputs must not download back what it just uploaded")

    class FakeBucket:
        def __init__(self, name: str):
            self.name = name

        def blob(self, key: str) -> FakeBlob:
            return FakeBlob(self.name, key)

    class FakeClient:
        def bucket(self, name: str) -> FakeBucket:
            return FakeBucket(name)

    fake_storage = types.ModuleType("google.cloud.storage")
    fake_storage.Client = FakeClient
    monkeypatch.setattr("google.cloud.storage.Client", FakeClient)
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")

    async def noop_report(*a, **k):
        pass

    monkeypatch.setattr(progress, "report", noop_report)
    monkeypatch.setattr(progress, "_completed", [])
    monkeypatch.setattr(graph, "assert_canonical_window_open", lambda day: None)

    async def fake_build_modal_payload(state, state_gcs_uri=""):
        # Real _build_pipeline_modal_prediction_payload mutates state in place (5 Modal keys)
        state["paired_nav_l3_dispatch"] = {"status": "ready"}
        state["pipeline_modal_sequence_input_contract"] = {"version": "v1"}
        return {"run_id": state["producer_run_id"], "state_gcs_uri": state_gcs_uri}

    spawn_seen: list[dict] = []

    def fake_spawn(modal_payload):
        spawn_seen.append(dict(modal_payload))
        return {"function_call_id": "fc-657", "function_name": "predict", "n_input": 1}

    monkeypatch.setattr(graph, "_build_pipeline_modal_prediction_payload", fake_build_modal_payload)
    monkeypatch.setattr(graph, "_spawn_pipeline_prediction_bundle_from_artifact", fake_spawn)

    state = {
        "run_date": "2026-12-10",
        "producer_run_id": "pipeline-v2:2026-12-10:test",
        "payloads": [{"symbol": "2330", "prices": [{"date": "2026-12-10", "close": 1000.0}]}],
        "active_stocks": [{"id": 1, "symbol": "2330"}],
        "errors": [],
    }

    with caplog.at_level(logging.INFO, logger="runtime_phase"):
        res = asyncio.run(graph._continue_pipeline_after_l2(state))

    assert res["status"] == "deferred"
    # P1-1: ZERO download_as_bytes calls!
    assert download_calls == []
    # Exactly 3 uploads: (1) partial_state before build, (2) checkpoints/<sha>.json.gz, (3) partial_state after build (:5676)
    assert len(uploads) == 3
    partial_1_key, partial_1_raw = uploads[0]
    ckpt_key, ckpt_raw = uploads[1]
    partial_2_key, partial_2_raw = uploads[2]

    assert partial_1_key.endswith("/partial_state.json.gz")
    assert ckpt_key.startswith(pie.PREFIX) and "/checkpoints/" in ckpt_key
    # Checkpoint bytes and digest must match Upload 1 in-memory bytes identically
    assert ckpt_raw == partial_1_raw
    expected_sha = hashlib.sha256(partial_1_raw).hexdigest()
    assert ckpt_key.endswith(f"/checkpoints/{expected_sha}.json.gz")

    # :5676 second upload MUST still exist and contain the mutated Modal fields
    assert partial_2_key == partial_1_key
    restored_2 = graph.decode_pipeline_state_envelope(partial_2_raw)["state"]
    assert restored_2["paired_nav_l3_dispatch"] == {"status": "ready"}
    assert restored_2["pipeline_modal_sequence_input_contract"] == {"version": "v1"}
    assert spawn_seen[0]["state_gcs_uri"] == f"gs://test-bucket/{partial_2_key}"

    # P1-3: measured_phase sub-timings emitted for encode, upload, seal
    phase_logs = "\n".join(rec.getMessage() for rec in caplog.records)
    for phase_name in ("seal_l2_inputs.encode", "seal_l2_inputs.upload", "seal_l2_inputs.seal"):
        assert f"phase={phase_name}" in phase_logs


def test_p1_2_node_load_market_env_probes_adaptive_kv_once_and_matches_direct_loader(monkeypatch):
    from graphs import daily_pipeline_v2 as graph
    from services import payload_builder as pb

    kv_calls: list[str] = []
    base_adaptive_payload = {
        "computed_at": "2026-12-10T01:00:00Z",
        "regime": "neutral",
        "provenance": {
            "schema_version": "adaptive-params-v2",
            "computed_at": "2026-12-10T01:00:00Z",
            "source": "kv_base",
        },
        "confidence_delta": 0.02,
    }
    regime_payload = {
        "schema_version": "market-regime-state-v1",
        "label": "bull_market",
        "source": "hmm",
        "updated_at": "2026-12-10T01:00:00Z",
    }

    def fake_get_json(key, default=None):
        kv_calls.append(key)
        if key == "ml:adaptive_params":
            return dict(base_adaptive_payload)
        if key == "market_regime_state":
            return dict(regime_payload)
        return default

    def fake_get(key, *a, **k):
        kv_calls.append(key)
        return None

    monkeypatch.setattr(pb.kv_client, "get_json", fake_get_json)
    monkeypatch.setattr(pb.kv_client, "get", fake_get)
    monkeypatch.setattr(graph.kv_client, "get_json", fake_get_json)
    monkeypatch.setattr(graph.kv_client, "get", fake_get)
    monkeypatch.setattr(pb.MARKET_D1_CLIENT, "query", lambda *a, **k: [])
    monkeypatch.setattr(pb.CORE_D1_CLIENT, "query", lambda *a, **k: [])
    monkeypatch.setattr(pb, "_load_lifecycle_weights_from_registry", lambda: {})
    monkeypatch.setattr(
        "services.trading_config_loader.load_merged_trading_config_with_contract",
        lambda: types.SimpleNamespace(
            config={"barrier": {}, "l4Distribution": {}},
            contract=types.SimpleNamespace(degraded=False, to_dict=lambda: {}),
        ),
    )
    monkeypatch.setattr(graph, "_resolve_runtime_regime_contract", lambda *a, **k: {"regime": "bull"})
    monkeypatch.setattr("services.premarket_pipeline.enabled", lambda: False)

    state = {"run_date": "2026-12-10", "active_stocks": []}
    out = asyncio.run(graph.node_load_market_env(state))

    adaptive_key_calls = [k for k in kv_calls if k.startswith("ml:adaptive_params")]
    # P1-2 + Card #662: single base-key adaptive read (0 dated 404s) + 1 regime read = 2 KV GETs (down from 10 / 20).
    assert adaptive_key_calls == ["ml:adaptive_params"], f"Unexpected adaptive KV probes: {adaptive_key_calls}"
    node_adaptive_and_regime = [k for k in kv_calls if k.startswith("ml:adaptive_params") or "regime" in k]
    assert node_adaptive_and_regime == ["ml:adaptive_params", "market_regime_state"]

    # Field-for-field parity + exact KV count parity (2 GETs) with direct load_effective_adaptive_params(run_date=...)
    kv_calls.clear()
    direct = pb.load_effective_adaptive_params(run_date="2026-12-10")
    direct_adaptive_and_regime = [k for k in kv_calls if k.startswith("ml:adaptive_params") or "regime" in k]
    assert direct_adaptive_and_regime == ["ml:adaptive_params", "market_regime_state"]
    assert node_adaptive_and_regime == direct_adaptive_and_regime
    assert out["adaptive_params"] == direct
    assert out["adaptive_params"].get("runtime_source_key") == "ml:adaptive_params"
    assert out["adaptive_params"].get("provenance") == direct.get("provenance")


def test_p1_4_apply_serving_version_coverage_borrows_same_contract_peer_lag():
    from services.model_ic_tracker import (
        AWAITING_LABELS_CAUSE,
        IC_EVALUATION_SEMANTIC_VERSION,
        IC_TARGET_SEMANTIC_VERSION,
        apply_serving_version_coverage,
    )

    base_contract = {
        "semantic_version": IC_EVALUATION_SEMANTIC_VERSION,
        "target": "actual_return_pct",
        "target_semantic_version": IC_TARGET_SEMANTIC_VERSION,
        "min_dates": 10,
    }
    different_horizon_contract = {
        "semantic_version": IC_EVALUATION_SEMANTIC_VERSION,
        "target": "actual_return_pct",
        "target_semantic_version": "forward-20d-different-horizon-v1",
        "min_dates": 10,
    }

    new_models = [
        "ALSTM", "LightGBM_MKT0", "ExtraTrees_MKT0", "PatchTST",
        "iTransformer", "TimeXer", "TabM_MKT9", "GraphSAGE",
    ]
    per_model_ic = {
        "ExtraTrees": {
            "status": "insufficient_samples",
            "root_cause": "artifact_version_mismatch",
            "evaluation_contract": dict(base_contract),
        },
        **{
            m: {
                "status": "insufficient_samples",
                "root_cause": "prediction_missing",
                "evaluation_contract": dict(base_contract),
            }
            for m in new_models
        },
        "OtherHorizonModel": {
            "status": "insufficient_samples",
            "root_cause": "prediction_missing",
            "evaluation_contract": dict(different_horizon_contract),
        },
    }
    et_sample = {"prediction_date": "2026-11-27", "known_date": "2026-12-04"}
    coverage = {
        "ExtraTrees": {
            "version": "v-s9",
            "labelled_dates": 0,
            "first_prediction_date": None,
            "latest_labelled_prediction_date": "2026-11-27",
            "label_lag_sample": dict(et_sample),
            "unlabelled_dates": ["2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10"],
        },
        **{
            m: {
                "version": "v-s9",
                "labelled_dates": 0,
                "first_prediction_date": None,
                "latest_labelled_prediction_date": None,
                "label_lag_sample": None,
                "unlabelled_dates": ["2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10"],
            }
            for m in new_models
        },
        "OtherHorizonModel": {
            "version": "v-20d",
            "labelled_dates": 0,
            "first_prediction_date": None,
            "latest_labelled_prediction_date": None,
            "label_lag_sample": None,
            "unlabelled_dates": ["2026-12-07"],
        },
    }

    apply_serving_version_coverage(per_model_ic, coverage)

    et_cov = per_model_ic["ExtraTrees"]["serving_version_coverage"]
    assert et_cov["label_lag_sample"] == et_sample
    assert et_cov["label_lag_sample_source"] == "self"
    assert et_cov["cohort_label_lag_sample"] is None

    for m in new_models:
        assert per_model_ic[m]["root_cause"] == AWAITING_LABELS_CAUSE
        cov = per_model_ic[m]["serving_version_coverage"]
        # Own label_lag_sample remains None for backward compatibility with older Workers
        assert cov["label_lag_sample"] is None
        assert cov["label_lag_sample_source"] == "cohort_peer"
        assert cov["cohort_label_lag_sample"] == {**et_sample, "peer_model": "ExtraTrees"}

    # Different horizon / evaluation contract must NOT borrow ExtraTrees' lag
    other_cov = per_model_ic["OtherHorizonModel"]["serving_version_coverage"]
    assert other_cov["cohort_label_lag_sample"] is None
    assert other_cov["label_lag_sample_source"] is None

    # When NO peer has a lag sample, cohort_label_lag_sample stays None
    no_peer_ic = {
        "NewOnly": {
            "status": "insufficient_samples",
            "root_cause": "prediction_missing",
            "evaluation_contract": dict(base_contract),
        }
    }
    no_peer_cov = {
        "NewOnly": {
            "version": "v1",
            "labelled_dates": 0,
            "first_prediction_date": None,
            "latest_labelled_prediction_date": None,
            "label_lag_sample": None,
            "unlabelled_dates": ["2026-12-07"],
        }
    }
    apply_serving_version_coverage(no_peer_ic, no_peer_cov)
    assert no_peer_ic["NewOnly"]["serving_version_coverage"]["cohort_label_lag_sample"] is None
    assert no_peer_ic["NewOnly"]["serving_version_coverage"]["label_lag_sample_source"] is None
