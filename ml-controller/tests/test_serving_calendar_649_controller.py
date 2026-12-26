"""Card #649 controller tests: full-market reference sessions (`price_session_dates(close.parquet)`
+ `official_calendar_sha256`), Modal dispatch, calendar receipt logging, and existing R33
model-unavailable alerting on whole-batch failure."""
from __future__ import annotations

import asyncio
import hashlib
import io
import json

import polars as pl
import pytest

from graphs import daily_pipeline_v2 as graph
from services.r33_serving_inputs import COVERAGE_LOG_CRON
from services.training_price_capture import PRICE_FIELDS, load_training_price_capture


class _Bucket:
    name = "fixture"

    def __init__(self):
        self.data: dict[str, bytes] = {}

    def blob(self, path: str):
        owner = self

        class _Blob:
            def exists(self):
                return path in owner.data

            def download_as_bytes(self):
                return owner.data[path]

            def download_as_text(self):
                return owner.data[path].decode()

        return _Blob()


def _capture_bucket(
    *,
    dates,
    n_market_symbols: int = 105,
    values_0050=None,
    official_calendar_sha256: str | None = "c" * 64,
    market_missing_day_idx: int | None = None,
):
    bucket = _Bucket()
    root = "capture/raw/daily_price_full_vintage"
    checksums = {}
    n = len(dates)
    base_vals = {
        "open": [100.0 + i for i in range(n)],
        "close": [101.0 + i for i in range(n)],
        "high": [102.0 + i for i in range(n)],
        "low": [99.0 + i for i in range(n)],
        "volume": [1000.0 + i * 10 for i in range(n)],
        "value": [101000.0 + i * 100 for i in range(n)],
        "adj_close": [50.5 + i * 0.5 for i in range(n)],
        "adj_open": [50.0 + i * 0.5 for i in range(n)],
    }
    for field in PRICE_FIELDS:
        cols: dict[str, list] = {"date": dates, "3004": list(base_vals[field])}
        for s_i in range(n_market_symbols):
            sym = f"{5000 + s_i}"
            vals = list(base_vals[field])
            if market_missing_day_idx is not None and field == "close":
                vals[market_missing_day_idx] = None
            cols[sym] = vals
        if values_0050 is not None:
            cols["0050"] = list(values_0050)
        buf = io.BytesIO()
        pl.DataFrame(cols).write_parquet(buf)
        raw = buf.getvalue()
        bucket.data[f"{root}/{field}.parquet"] = raw
        checksums[field] = hashlib.sha256(raw).hexdigest()
    manifest = {
        "schema_version": "finlab-adjusted-price-single-capture-v1",
        "capture_id": "capture-649",
        "end_date": dates[-1],
        "checksums": checksums,
        **({"official_calendar_sha256": official_calendar_sha256} if official_calendar_sha256 is not None else {}),
    }
    bucket.data[f"{root}/manifest.json"] = json.dumps(manifest).encode()
    seq = {
        "status": "ready",
        "output_gcs_prefix": "seq",
        "lane_reports": [
            {
                "lane": "daily_price",
                "source_uri": {
                    "capture_id": "capture-649",
                    "close": f"gs://fixture/{root}/adj_close.parquet",
                    "open": f"gs://fixture/{root}/adj_open.parquet",
                    "checksums": checksums,
                },
            }
        ],
    }
    seq["manifest_checksum"] = hashlib.sha256(
        json.dumps(seq, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    bucket.data["seq/prep/sequence_manifest.json"] = json.dumps(seq).encode()
    return bucket


def test_load_training_price_capture_uses_full_market_sessions_and_requires_official_calendar_sha():
    dates = ["2025-06-10", "2025-06-11", "2025-06-12", "2025-06-13", "2025-06-16", "2025-06-17"]
    # 1. Normal full-market capture with official_calendar_sha256 + 0050 halted 5 consecutive days -> all 6 sessions kept!
    _, _, proof_0050_halted = load_training_price_capture(
        _capture_bucket(dates=dates, values_0050=[180.0, None, None, None, None, None]),
        sequence_gcs_prefix="seq",
        stock_rows=[{"id": 1, "symbol": "3004"}],
        prices_lookback=100,
        run_date=dates[-1],
        prior_prices={},
        prior_indicators={},
    )
    assert proof_0050_halted["official_calendar_sha256"] == "c" * 64
    assert proof_0050_halted["reference_sessions"] == dates

    # 2. Entire market missing a day (all market columns null on index 3) -> that day omitted from reference_sessions!
    _, _, proof_mkt_gap = load_training_price_capture(
        _capture_bucket(dates=dates, market_missing_day_idx=3),
        sequence_gcs_prefix="seq",
        stock_rows=[{"id": 1, "symbol": "3004"}],
        prices_lookback=100,
        run_date=dates[-1],
        prior_prices={},
        prior_indicators={},
    )
    assert proof_mkt_gap["reference_sessions"] == [d for i, d in enumerate(dates) if i != 3]

    # 3. Missing or blank official_calendar_sha256 -> fail-closed (reference_sessions == [], sha == None)!
    for bad_sha in (None, "", "   "):
        _, _, proof_unverified = load_training_price_capture(
            _capture_bucket(dates=dates, official_calendar_sha256=bad_sha),
            sequence_gcs_prefix="seq",
            stock_rows=[{"id": 1, "symbol": "3004"}],
            prices_lookback=100,
            run_date=dates[-1],
            prior_prices={},
            prior_indicators={},
        )
        assert proof_unverified["official_calendar_sha256"] is None
        assert proof_unverified["reference_sessions"] == []


def test_serving_expected_sessions_helper_requires_official_calendar_sha_and_never_substitutes():
    dates = ["2026-09-25", "2026-09-28", "2026-09-29", "2026-09-30"]
    state_ok = {
        "run_date": "2026-09-29",
        "payload_source_observations": {
            "single_capture_binding": {
                "price_capture": {
                    "official_calendar_sha256": "c" * 64,
                    "reference_sessions": dates,
                }
            }
        },
    }
    assert graph._serving_expected_sessions(state_ok) == ["2026-09-25", "2026-09-28", "2026-09-29"]

    # Missing or empty official_calendar_sha256 -> None (fail closed even if reference_sessions present!)
    for bad_sha in (None, "", "   "):
        state_no_sha = {
            "run_date": "2026-09-29",
            "payload_source_observations": {
                "single_capture_binding": {
                    "price_capture": {
                        **({"official_calendar_sha256": bad_sha} if bad_sha is not None else {}),
                        "reference_sessions": dates,
                    }
                }
            },
        }
        assert graph._serving_expected_sessions(state_no_sha) is None

    # Empty or missing reference_sessions -> None (fail closed)
    state_empty = {
        "run_date": "2026-09-29",
        "payload_source_observations": {
            "single_capture_binding": {
                "price_capture": {"official_calendar_sha256": "c" * 64, "reference_sessions": []}
            }
        },
    }
    assert graph._serving_expected_sessions(state_empty) is None


@pytest.mark.parametrize("target_model,bundle_key,reason", [
    ("ALSTM", "alstm_raw", "serving_calendar_session_missing"),
    ("TimeXer", "timexer_raw", "serving_calendar_reference_missing"),
])
def test_r33_whole_batch_calendar_failure_triggers_existing_model_unavailable_alert(
    monkeypatch, target_model, bundle_key, reason
):
    """End-to-end controller check: whole-batch unavailable ALSTM or TimeXer flows into
    existing R33 coverage ops error log + r33_model_missing_for_day alert."""
    from copy import deepcopy
    from app import serving_resolver as R
    from services import cost_tracker, d1_domain_client, paired_nav_collection, r33_rank_pool
    from services.paired_nav_journal import digest
    from services.r33_calibration_job import POOL_SOURCE
    from services.r33_crossfit_serving import ESTIMATOR
    from services.r33_ensemble import build_ensemble
    from services.r33_isotonic_calibration import build_payload, pava
    from daily_capture_test_dependency import attach_frozen_capture_fixture

    day = "2026-09-09"
    symbols = ["2330", "2317", "2454", "2303", "2881"]
    models = ("LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "ALSTM")
    ext = {"LightGBM": "joblib", "ExtraTrees": "joblib", "TabM": "pt", "GNN": "pt", "TimeXer": "pt", "ALSTM": "pt"}
    calibration = build_payload(
        model_order=models,
        blocks=pava([-1.0, -0.2, 0.3, 1.0], [-0.02, 0.0, 0.01, 0.03], [1, 1, 1, 1]),
        variant="mean_z",
        horizon_sessions=5,
        inputs={"estimator": ESTIMATOR, "source_calibration_checksum": "5" * 64},
        diagnostics={},
    )
    ensemble = build_ensemble(
        cohort_id="c649",
        base_artifacts={
            m: {"artifact_id": f"{m}:c649", "version": f"{m}-v1", "checksum": "sha256:" + "a" * 64}
            for m in models
        },
        source_bundle={
            "path": "r33/monthly_candidates/c649/bundle.json",
            "sha256": "d" * 64,
            "manifest_checksum": "f" * 64,
            "oof_checks_checksum": "c" * 64,
            "source_calibration_checksum": "5" * 64,
        },
        serving_calibration=calibration,
        validation={
            "decision": "PASS",
            "oof_checks_status": "pass",
            "pit_certified": True,
            "pit_certification_sha256": "9" * 64,
        },
    )
    pool_models, reg_rows = {}, []
    for m in models:
        ident = ensemble["base_artifacts"][m]
        seq = None
        if m == "TimeXer":
            seq = {
                "schema_version": "model-serving-sequence-contract-v1",
                "source": "model_artifact_registry",
                "model": m,
                "artifact_id": ident["artifact_id"],
                "version": ident["version"],
                "seq_len": 168,
                "pred_len": 5,
                "timexer": {"variant": "price", "feature_history_schema": "formal137-pit-asof-source-quality-v3"},
            }
        graph_sem = R.FORMAL_GNN_GRAPH_SEMANTIC_VERSION if m == "GNN" else None
        pool_models[m] = {
            "status": "active",
            "version": ident["version"],
            "gcs_path": f"universal/{m.lower()}/v.{ext[m]}",
            "metadata_path": f"universal/{m.lower()}/metadata_v.json",
            "serving_artifact_id": ident["artifact_id"],
            "checksum": ident["checksum"],
            "serving_eligible": True,
            "target_semantic_version": graph.LABEL_SCHEMA_VERSION,
            "feature_semantic_version": R.FORMAL_FEATURE_SEMANTIC_VERSION,
            "gnn_graph_semantic_version": graph_sem,
            "sequence_contract": seq,
        }
        reg_rows.append({
            "artifact_id": ident["artifact_id"],
            "model_name": m,
            "version": ident["version"],
            "artifact_path": pool_models[m]["gcs_path"],
            "metadata_path": pool_models[m]["metadata_path"],
            "checksum": ident["checksum"],
            "state": "production",
            "offline_gate_decision": "PASS",
            "live_gate_status": "not_started",
            "metadata_schema_version": "model-artifact-v2",
            "registry_target_semantic_version": graph.LABEL_SCHEMA_VERSION,
            "registry_feature_semantic_version": R.FORMAL_FEATURE_SEMANTIC_VERSION,
            "registry_gnn_graph_semantic_version": graph_sem,
        })
    pool = {"models": pool_models, "shadow_models": {}, "formal_layer3_slots": {}}
    manifest, manifest_digest = graph._build_pipeline_modal_serving_manifest(
        pool, registry_rows=reg_rows, active8_ensemble=ensemble
    )
    payloads = [
        {"symbol": s, "stock_meta": {"market_segment": "LISTED"},
         "prices": [{"date": day, "close": 100.0, "adj_close": 100.0}]}
        for s in symbols
    ]
    series = [{"symbol": s, "prices": [100.0] * 200} for s in symbols]
    state = {
        "run_date": day,
        "producer_run_id": f"card-649-alert-{target_model.lower()}",
        "decision_universe_frozen_at": day + "T10:00:00Z",
        "payloads": payloads,
        "l3_payloads": deepcopy(payloads),
        "screener_run_id": "run-1",
        "r33_holdings": [],
        "trading_config": {"fees": {"commission": 0.001425, "tax": 0.003}},
        "pipeline_modal_serving_context": {
            "schema_version": "pipeline-modal-serving-context-v1",
            "serving_pool": graph._pipeline_modal_runtime_pool_from_manifest(pool, manifest),
            "serving_manifest": manifest,
            "serving_manifest_digest": manifest_digest,
            "model_status": {r["model"]: r["effective_status"] for r in manifest["models"]},
            "active_versions": {r["model"]: r["version"] for r in manifest["models"]},
            "pool_versions_loaded": True,
            "expected_source_sha": "a" * 40,
        },
    }
    monkeypatch.setattr(graph, "build_state_space_series_from_payloads", lambda _: deepcopy(series))
    monkeypatch.setattr(graph, "enrich_state_space_series_with_long_history", lambda *a, **k: (deepcopy(series), {}))
    monkeypatch.setattr(graph.LEARNING_D1_CLIENT, "query", lambda *a, **k: [])
    monkeypatch.setattr(graph, "_pipeline_modal_prediction_callback_url", lambda: "https://never.invalid")
    monkeypatch.setattr(graph, "_pipeline_modal_prediction_callback_token", lambda: "test")
    attach_frozen_capture_fixture(state, series)
    state["timexer_feature_source"] = {
        **state["timexer_feature_source"],
        "schema_version": "timexer-feature-source-v1",
        "training_dispatched": False,
        "source_gcs_prefix": "universal/oof_forward_prep_v2/t",
    }
    packet = {k: v for k, v in state["payload_source_observations"].items() if k != "source_checksum"}
    packet["single_capture_binding"]["feature_source_digest"] = digest(state["timexer_feature_source"])
    packet["single_capture_binding"]["price_capture"]["official_calendar_sha256"] = "c" * 64
    packet["single_capture_binding"]["price_capture"]["reference_sessions"] = [day]
    packet["source_checksum"] = digest(packet)
    state["payload_source_observations"] = packet
    frozen = {k: v for k, v in state["pipeline_sequence_observations"].items() if k != "source_checksum"}
    frozen["metadata"]["source_packet_checksum"] = packet["source_checksum"]
    frozen["source_checksum"] = digest(frozen)
    state["pipeline_sequence_observations"] = frozen

    request = asyncio.run(graph._build_pipeline_modal_prediction_payload(state, state_gcs_uri="gs://isolated-test/s.json"))
    assert request["expected_sessions"] == [day]

    bundle = {
        k: deepcopy(request[k])
        for k in (
            "run_date", "run_id", "state_gcs_uri", "serving_manifest_digest", "slot_artifact_identities",
            "active_artifact_identities", "active8_shadow_artifact_identities", "serving_coverage",
            "sequence_input_contract", "sequence_dataset_meta",
        )
    }
    bundle.update(
        schema_version="pipeline-modal-prediction-bundle-v1",
        n_input=len(symbols),
        modal_source_sha="a" * 40,
        active_artifact_versions={n: i["version"] for n, i in request["active_artifact_identities"].items()},
        active8_sequence_shadow_raw={"schema_version": "active8-sequence-shadow-bundle-v1",
                                     "production_effect": False, "vote_weight": 0.0, "candidates": {}},
        predict_batch_v2_results=[
            {"symbol": s, "rank_scores": {n: (i + 1) / 6.0 for n in ("LightGBM", "ExtraTrees", "TabM")}}
            for i, s in enumerate(symbols)
        ],
        gnn_graphsage_raw={"results": [{"symbol": s, "rank_score": (i + 1) / 6.0} for i, s in enumerate(symbols)]},
        timexer_raw={"results": [{"symbol": s, "forecast_pct": (i + 1) * 0.01, "available": True} for i, s in enumerate(symbols)]},
        alstm_raw={"results": [{"symbol": s, "raw_score": (i + 1) * 0.1, "rank_score": (i + 1) / 6.0, "available": True}
                               for i, s in enumerate(symbols)]},
    )
    bundle[bundle_key] = {
        "results": [
            {
                "symbol": s,
                "raw_score": None,
                "available": False,
                "reason": reason,
                "error": reason,
                **({"forecast_pct": None} if target_model == "TimeXer" else {}),
            }
            for s in symbols
        ],
        "receipt": {
            "calendar_status": reason,
            "calendar_sessions": 59,
            "dropped_sessions": [],
            "missing_sessions": ["2026-09-01"] if reason == "serving_calendar_session_missing" else [],
            "reason_counts": {reason: len(symbols)},
        },
    }
    state["modal_prediction_bundle"] = bundle

    async def _no_cost(*a, **k):
        return None

    logged = []

    class _Ops:
        def query(self, *a, **k):
            raise AssertionError("faked")

        def execute(self, sql, params):
            logged.append(params)

    monkeypatch.setattr(cost_tracker, "record_compute_profile_event", _no_cost)
    monkeypatch.setattr(d1_domain_client, "client_proxy_for_domain", lambda domain: _Ops())
    monkeypatch.setattr(
        r33_rank_pool,
        "load_serving_pool",
        lambda query, **kw: (
            list(symbols),
            {"source": POOL_SOURCE, "signal_date": day, "screener_run_id": "run-1", "membership_sha256": "p" * 64},
        ),
    )
    monkeypatch.setattr(
        paired_nav_collection,
        "baseline_model_identity",
        lambda manifest: {
            "schema_version": "paired-nav-formal-ml-baseline-v1",
            **{k: ensemble[k] for k in r33_rank_pool.IDENTITY_FIELDS},
        },
    )

    with pytest.raises(RuntimeError, match=f"^r33_model_missing_for_day:{target_model}$"):
        asyncio.run(graph.node_ml_predict(state))
    assert len(logged) == 1
    assert logged[0][:2] == ["error", COVERAGE_LOG_CRON]
    meta = json.loads(logged[0][3])
    assert meta["models_fully_missing"] == [target_model]
    assert meta["model_errors_by_model"][target_model] == {reason: len(symbols)}
