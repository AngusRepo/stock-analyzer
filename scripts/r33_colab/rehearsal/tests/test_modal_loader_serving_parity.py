"""Real-artifact serving parity tests for `modal_ephemeral_loader` (CR r2 F1 & F4).

CI routing contract (F4):
- In CI `r33_colab` suite (controller venv without torch/modal/neuralforecast): tests skip
  with an explicit reason string (surfaced via `pytest -rs`).
- In CI `service` suite (`ci/run_suite.sh`, with `REQUIRE_REHEARSAL_SERVICE_TESTS=1`):
  all merged model families (ExtraTrees, LightGBM, TabM, GNN, ALSTM, PatchTST, iTransformer,
  TimeXer) plus real `modal.App` zero-collision check MUST execute and pass with 0 diff
  against the live serving functions. Missing deps FAIL CLOSED when
  `REQUIRE_REHEARSAL_SERVICE_TESTS=1`.
- ModernNCA and MASTER (`app.modernnca_family`, `app.master_family`) are not yet merged on
  `main`: those two parity tests explicitly skip with reason until merged, and execute
  automatically once those modules exist in `ml-service/app/`.
"""
from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import pickle
import shutil
import subprocess
import sys
from typing import Any

import numpy as np
import pytest

from scripts.r33_colab.rehearsal.check_gc2_d7 import _check_v3_type_invariants
from scripts.r33_colab.rehearsal.modal_ephemeral_loader import (
    _load_serving_in_modal_container,
    build_modal_image_mounts,
    resolve_model_type_spec,
    resolve_verified_image_id,
)
from scripts.r33_colab.rehearsal.tests.conftest import REPO_ROOT

_REQUIRE_SERVICE = os.environ.get("REQUIRE_REHEARSAL_SERVICE_TESTS") == "1"


def _require_deps(*modules: str, allow_oserror_local: bool = False) -> None:
    """Require runtime dependencies; fail closed in `service` suite, skip with reason in controller venv."""
    missing: list[str] = []
    for mod in modules:
        if importlib.util.find_spec(mod) is None:
            missing.append(mod)
            continue
        try:
            __import__(mod)
        except OSError as exc:
            if allow_oserror_local and not _REQUIRE_SERVICE:
                pytest.skip(f"local shared-lib load error for {mod} ({exc}); enforced in Linux CI service suite")
            raise
    if missing:
        msg = (
            f"missing ml-service dependencies {missing}; "
            "enforced in CI service suite with REQUIRE_REHEARSAL_SERVICE_TESTS=1"
        )
        if _REQUIRE_SERVICE:
            pytest.fail(f"REQUIRE_REHEARSAL_SERVICE_TESTS=1 set, but {msg}")
        pytest.skip(msg)


def _sha256_prefixed(raw: bytes) -> str:
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def test_parity_extratrees_npz_zero_diff() -> None:
    _require_deps("sklearn", "scipy")
    from sklearn.ensemble import ExtraTreesRegressor

    from app.artifact_runtime_versions import load_tree_artifact_with_health
    from app.extratrees_npz import save_extratrees_npz

    rng = np.random.default_rng(101)
    n_rows, n_feat = 10, 6
    x = rng.normal(0.0, 1.0, size=(n_rows, n_feat)).astype(np.float32)
    y = (x[:, 0] * 0.8 - x[:, 2] * 0.4).astype(np.float64)
    model = ExtraTreesRegressor(n_estimators=5, max_depth=3, random_state=42, n_jobs=1).fit(x, y)
    art_bytes = save_extratrees_npz(model)

    loaded, health = load_tree_artifact_with_health(io.BytesIO(art_bytes), artifact_name="ExtraTrees.npz")
    assert health["status"] == "ok"
    expected = np.asarray(loaded.predict(x), dtype=np.float64).reshape(-1)

    symbols = [f"{2300 + i:04d}" for i in range(n_rows)]
    meta = {
        "model_name": "ExtraTrees",
        "version": "v-parity",
        "checksum": _sha256_prefixed(art_bytes),
        "feature_names": [f"f{i}" for i in range(n_feat)],
    }
    res = _load_serving_in_modal_container({
        "alias": "ExtraTrees",
        "base_family": "ExtraTrees",
        "artifact_filename": "ExtraTrees.npz",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "feature_names": [f"f{i}" for i in range(n_feat)],
            "features": x.tolist(),
        },
    })
    assert res["loaded_ok"] is True
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)


def test_parity_lightgbm_txt_zero_diff() -> None:
    _require_deps("lightgbm", "scipy", allow_oserror_local=True)
    import lightgbm as lgb

    from app.artifact_runtime_versions import load_tree_artifact_with_health

    rng = np.random.default_rng(102)
    n_rows, n_feat = 24, 6
    x = rng.normal(0.0, 1.0, size=(n_rows, n_feat)).astype(np.float32)
    y = (x[:, 0] * 0.6 + x[:, 1] * 0.3 - x[:, 2] * 0.2).astype(np.float64)
    ds = lgb.Dataset(x, label=y)
    booster = lgb.train(
        {"objective": "regression", "num_leaves": 4, "min_data_in_leaf": 2, "verbose": -1, "seed": 42, "num_threads": 1},
        ds,
        num_boost_round=4,
    )
    art_bytes = booster.model_to_string().encode("utf-8")

    loaded, health = load_tree_artifact_with_health(io.BytesIO(art_bytes), artifact_name="LightGBM.txt")
    assert health["status"] == "ok"
    expected = np.asarray(loaded.predict(x), dtype=np.float64).reshape(-1)

    symbols = [f"{2300 + i:04d}" for i in range(n_rows)]
    meta = {
        "model_name": "LightGBM",
        "version": "v-parity",
        "checksum": _sha256_prefixed(art_bytes),
        "feature_names": [f"f{i}" for i in range(n_feat)],
    }
    res = _load_serving_in_modal_container({
        "alias": "LightGBM",
        "base_family": "LightGBM",
        "artifact_filename": "LightGBM.txt",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "feature_names": [f"f{i}" for i in range(n_feat)],
            "features": x.tolist(),
        },
    })
    assert res["loaded_ok"] is True
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)


def test_parity_tabm_pt_zero_diff() -> None:
    _require_deps("torch", "tabm", "scipy")
    import torch

    from app.tabm_batch_runtime import TabMArtifact, _build_tabm_ranker, predict_tabm_scores
    from app.tabm_output_contract import MEMBER_CONTRACT

    torch.manual_seed(42)
    rng = np.random.default_rng(103)
    n_rows, n_feat = 8, 5
    x = rng.normal(3.0, 2.5, size=(n_rows, n_feat)).astype(np.float32)

    arch = {"type": "tabm", "n_features": n_feat}
    meta: dict[str, Any] = {
        "model_name": "TabM",
        "version": "v-parity",
        "output_contract": MEMBER_CONTRACT,
        "architecture": arch,
        "feature_names": [f"f{i}" for i in range(n_feat)],
        "feature_standardization": {
            "medians": [2.5, -1.0, 0.5, 3.0, 1.2],
            "scales": [1.5, 2.0, 0.8, 1.2, 3.0],
            "clip_value": 5.0,
        },
    }
    model = _build_tabm_ranker(arch, meta)
    model.eval()
    buf = io.BytesIO()
    torch.save({"state_dict": model.state_dict(), "architecture": arch, "metadata": meta}, buf)
    art_bytes = buf.getvalue()
    meta["checksum"] = _sha256_prefixed(art_bytes)

    expected = np.asarray(
        predict_tabm_scores(TabMArtifact(model=model, metadata=meta, source_path="TabM.pt", version="v-parity"), features=x),
        dtype=np.float64,
    ).reshape(-1)

    symbols = [f"{2300 + i:04d}" for i in range(n_rows)]
    res = _load_serving_in_modal_container({
        "alias": "TabM",
        "base_family": "TabM",
        "artifact_filename": "TabM.pt",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "feature_names": [f"f{i}" for i in range(n_feat)],
            "features": x.tolist(),
        },
    })
    assert res["loaded_ok"] is True
    assert res["weights_only_loaded"] is True
    assert res["loaded_via"] == "app.tabm_batch_runtime.predict_tabm_scores"
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)


def test_parity_gnn_pt_applies_standardization_and_real_graph_zero_diff() -> None:
    """CR r2 F1: GNN MUST call `predict_graphsage_scores` (feature_standardization + real graph edges, 0 diff)."""
    _require_deps("torch", "torch_geometric", "scipy")
    import torch

    from app.gnn_batch_runtime import GraphSAGEArtifact, _build_graphsage_ranker, predict_graphsage_scores
    from app.gnn_graph_contract import GNN_GRAPH_SEMANTIC_VERSION

    torch.manual_seed(7)
    rng = np.random.default_rng(104)
    n_nodes, n_feat = 10, 6
    # Intentionally large offset/scale so skipping `feature_standardization` causes large drift!
    x = rng.normal(25.0, 12.0, size=(n_nodes, n_feat)).astype(np.float32)
    arch = {"type": "graphsage", "n_features": n_feat, "hidden_dim": 16, "dropout": 0.0, "conv2_activation": "leaky_relu_0.01"}
    meta: dict[str, Any] = {
        "model_name": "GNN",
        "version": "v-parity",
        "architecture": arch,
        "feature_names": [f"f{i}" for i in range(n_feat)],
        "feature_standardization": {
            "medians": [20.0, 22.0, 25.0, 28.0, 24.0, 26.0],
            "scales": [8.0, 10.0, 12.0, 9.0, 11.0, 7.0],
            "clip_value": 4.0,
        },
        "graph_context": {
            "semantic_version": GNN_GRAPH_SEMANTIC_VERSION,
            "top_k": 4,
            "threshold": 0.1,
        },
    }
    context_records = [{"sector_factor": {"sector_key": f"sec_{i % 3}"}} for i in range(n_nodes)]

    model = _build_graphsage_ranker(arch)
    model.eval()
    buf = io.BytesIO()
    torch.save({"state_dict": model.state_dict(), "architecture": arch, "metadata": meta}, buf)
    art_bytes = buf.getvalue()
    meta["checksum"] = _sha256_prefixed(art_bytes)

    expected, graph_report = predict_graphsage_scores(
        GraphSAGEArtifact(model=model, metadata=meta, source_path="GNN.pt", version="v-parity"),
        node_features=x,
        price_series=[],
        context_records=context_records,
    )
    expected = np.asarray(expected, dtype=np.float64).reshape(-1)
    assert graph_report["edge_count"] > 0

    # Sanity check: naive unstandardized self-loop forward produces noticeably different scores.
    idx = torch.arange(n_nodes, dtype=torch.long)
    with torch.no_grad():
        naive = model(torch.from_numpy(x), torch.stack([idx, idx], dim=0)).numpy().astype(np.float64).reshape(-1)
    assert float(np.max(np.abs(naive - expected))) > 1e-3

    symbols = [f"{2300 + i:04d}" for i in range(n_nodes)]
    res = _load_serving_in_modal_container({
        "alias": "GNN",
        "base_family": "GNN",
        "artifact_filename": "GNN.pt",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "feature_names": [f"f{i}" for i in range(n_feat)],
            "features": x.tolist(),
            "context_records": context_records,
        },
    })
    assert res["loaded_ok"] is True
    assert res["loaded_via"] == "app.gnn_batch_runtime.predict_graphsage_scores"
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)


def test_parity_alstm_pt_predict_payloads_with_input_normalization_zero_diff() -> None:
    """CR r2 F1: ALSTM MUST call `app.alstm_family.predict_payloads` with checkpoint `input_normalization` (0 diff)."""
    _require_deps("torch", "scipy", "polars")
    from datetime import date, timedelta
    import polars as pl
    import torch

    from app import alstm_family as fam
    from app import serving_resolver
    from services.training_session_calendar import price_session_dates

    torch.manual_seed(11)
    rng = np.random.default_rng(105)
    symbols = ["2330", "2317", "2454", "2412"]
    n_days = 65
    start = date(2026, 9, 1)
    cal_days = [(start + timedelta(days=i)).isoformat() for i in range(n_days)]
    signal_date = cal_days[-1]
    # Full-market reference calendar via training_session_calendar.price_session_dates(close.parquet) (Card #649 F1+F3)
    market_close_buf = io.BytesIO()
    pl.DataFrame({
        "date": cal_days,
        **{f"{1000 + i:04d}": [100.0 + i * 0.1] * n_days for i in range(105)},
    }).write_parquet(market_close_buf)
    expected_sessions = price_session_dates(market_close_buf.getvalue())
    assert expected_sessions == cal_days

    payloads: list[dict[str, Any]] = []
    for sym_i, sym in enumerate(symbols):
        base = 50.0 + sym_i * 20.0
        bars: list[dict[str, Any]] = []
        for d_i, d_str in enumerate(cal_days):
            close_p = float(base + d_i * 0.3 + rng.normal(0.0, 0.5))
            open_p = float(close_p * 0.995)
            high_p = float(close_p * 1.015)
            low_p = float(close_p * 0.985)
            vol = float(10000.0 + d_i * 100.0 + sym_i * 500.0)
            bars.append({
                "date": d_str,
                "adj_close": close_p,
                "adj_open": open_p,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close_p,
                "volume": vol,
                "value": close_p * vol,
            })
        payloads.append({"symbol": sym, "prices": bars})

    arch = {"type": "alstm_gru", "d_feat": 6, "hidden_size": 16, "num_layers": 1, "dropout": 0.0}
    model = fam.build_model(arch)
    model.eval()
    norm_stats = {
        "method": "robust_zscore_median_mad",
        "median": [float(0.8 + 0.002 * i) for i in range(fam.N_FIELDS * fam.SEQ_LEN)],
        "scale": [float(0.25 + 0.001 * (i % 17)) for i in range(fam.N_FIELDS * fam.SEQ_LEN)],
        "clip": 3.0,
    }
    meta: dict[str, Any] = {
        "model_name": "ALSTM",
        "version": "v-parity",
        "target_semantic_version": serving_resolver.LABEL_SCHEMA_VERSION,
        "artifact_schema": fam.ARTIFACT_SCHEMA,
        "architecture": arch,
        "input_contract": {"schema_version": "alstm-alpha360-input-v1", "seq_len": fam.SEQ_LEN},
        "input_normalization": norm_stats,
        "price_capture": {
            "capture_id": "cap-alstm-parity",
            "checksums": {
                field: "a" * 64
                for field in ("open", "high", "low", "close", "volume", "value", "adj_open", "adj_close")
            },
        },
    }
    buf = io.BytesIO()
    torch.save({
        "state_dict": model.state_dict(),
        "architecture": arch,
        "input_normalization": norm_stats,
        "metadata": meta,
    }, buf)
    art_bytes = buf.getvalue()
    meta["checksum"] = _sha256_prefixed(art_bytes)

    expected_rows, _ = fam.predict_payloads(
        model, norm_stats, payloads, signal_date=signal_date, expected_sessions=expected_sessions, device="cpu"
    )
    expected = np.asarray([float(r["raw_score"]) for r in expected_rows], dtype=np.float64)

    # Sanity check: wrong (identity) normalization changes output significantly.
    id_norm = {"median": [0.0] * 360, "scale": [1.0] * 360}
    unnorm_rows, _ = fam.predict_payloads(
        model, id_norm, payloads, signal_date=signal_date, expected_sessions=expected_sessions, device="cpu"
    )
    unnorm = np.asarray([float(r["raw_score"]) for r in unnorm_rows], dtype=np.float64)
    assert float(np.max(np.abs(unnorm - expected))) > 1e-3

    res = _load_serving_in_modal_container({
        "alias": "ALSTM",
        "base_family": "ALSTM",
        "artifact_filename": "ALSTM.pt",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": signal_date,
            "symbols": symbols,
            "by_alias": {
                "ALSTM": {
                    "signal_date": signal_date,
                    "symbols": symbols,
                    "payloads": payloads,
                    "expected_sessions": expected_sessions,
                }
            },
        },
    })
    assert res["loaded_ok"] is True
    assert res["loaded_via"] == "app.alstm_family.predict_payloads"
    assert res["invariants"]["controller_metadata_check"]["status"] == "passed"
    assert res["invariants"]["serving_artifact_check"]["status"] == "passed"
    expected_image_id = resolve_verified_image_id(repo_root=REPO_ROOT)
    assert (
        _check_v3_type_invariants(
            resolve_model_type_spec("ALSTM"),
            {**res, "ephemeral_only": True, "deployed": False, "image_id": expected_image_id},
            expected_image_id=expected_image_id,
        )
        == []
    )
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)

    # Card #917 negative parity check: stripping `target_semantic_version` causes serving_artifact_check -> blocked -> FAIL!
    meta_no_tsv = dict(meta)
    meta_no_tsv.pop("target_semantic_version", None)
    res_no_tsv = _load_serving_in_modal_container({
        "alias": "ALSTM",
        "base_family": "ALSTM",
        "artifact_filename": "ALSTM.pt",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta_no_tsv).encode("utf-8"),
        "fixture_payload": {
            "as_of": signal_date,
            "symbols": symbols,
            "by_alias": {
                "ALSTM": {
                    "signal_date": signal_date,
                    "symbols": symbols,
                    "payloads": payloads,
                    "expected_sessions": expected_sessions,
                }
            },
        },
    })
    assert res_no_tsv["invariants"]["serving_artifact_check"]["status"] == "blocked"
    assert "artifact_target_semantic_missing" in str(res_no_tsv["invariants"]["serving_artifact_check"]["blocker"])
    errs_no_tsv = _check_v3_type_invariants(
        resolve_model_type_spec("ALSTM"),
        {**res_no_tsv, "ephemeral_only": True, "deployed": False, "image_id": expected_image_id},
        expected_image_id=expected_image_id,
    )
    assert any(e.startswith("serving_artifact_blocked:artifact_target_semantic_missing") for e in errs_no_tsv)

    # Card #649 F1 negative check: fixture omitting expected_sessions MUST fail explicitly (never synthesize from payloads).
    for bad_fx in (
        {"signal_date": signal_date, "symbols": symbols, "payloads": payloads},
        {"signal_date": signal_date, "symbols": symbols, "payloads": payloads, "expected_sessions": []},
    ):
        with pytest.raises(RuntimeError, match="alstm_serving_fixture_expected_sessions_missing"):
            _load_serving_in_modal_container({
                "alias": "ALSTM",
                "base_family": "ALSTM",
                "artifact_filename": "ALSTM.pt",
                "artifact_bytes": art_bytes,
                "metadata_bytes": json.dumps(meta).encode("utf-8"),
                "fixture_payload": {
                    "as_of": signal_date,
                    "symbols": symbols,
                    "by_alias": {"ALSTM": bad_fx},
                },
            })


@pytest.mark.parametrize("model_name", ["PatchTST", "iTransformer"])
def test_parity_neuralforecast_zip_patchtst_and_itransformer_zero_diff(model_name: str) -> None:
    """CR r2 F1: PatchTST & iTransformer MUST convert JSON fixture to DataFrame & call `_predict_horizon_by_id_with_column`."""
    _require_deps("torch", "neuralforecast", "safetensors", "pandas", "scipy")
    import pandas as pd
    import torch
    from neuralforecast import NeuralForecast
    from neuralforecast.models import PatchTST, iTransformer

    from app.neuralforecast_sequence_runtime import _predict_horizon_by_id_with_column
    from app.nf_artifact_safe import load_nf_artifact_safe, serialize_nf_safetensors_zip

    torch.manual_seed(17)
    rng = np.random.default_rng(106)
    symbols = ["2330", "2317", "2454"]
    seq_len, pred_len = 8, 2
    rows: list[dict[str, Any]] = []
    for s_i, sym in enumerate(symbols):
        for t in range(16):
            rows.append({"unique_id": sym, "ds": int(t), "y": float(100.0 + s_i * 5.0 + t * 0.4 + rng.normal(0.0, 0.2))})
    train_df = pd.DataFrame(rows)

    if model_name == "PatchTST":
        nf_model = PatchTST(
            h=pred_len,
            input_size=seq_len,
            patch_len=4,
            stride=2,
            hidden_size=8,
            n_heads=2,
            encoder_layers=1,
            max_steps=1,
            batch_size=3,
            random_seed=42,
            accelerator="cpu",
            devices=1,
            enable_progress_bar=False,
            enable_model_summary=False,
            logger=False,
        )
    else:
        nf_model = iTransformer(
            h=pred_len,
            input_size=seq_len,
            n_series=len(symbols),
            hidden_size=8,
            n_heads=2,
            e_layers=1,
            d_ff=16,
            max_steps=1,
            batch_size=3,
            valid_batch_size=len(symbols),
            random_seed=42,
            accelerator="cpu",
            devices=1,
            enable_progress_bar=False,
            enable_model_summary=False,
            logger=False,
        )

    nf = NeuralForecast(models=[nf_model], freq=1)
    nf.fit(df=train_df)
    zip_bytes = serialize_nf_safetensors_zip(nf)

    reloaded = load_nf_artifact_safe(zip_bytes)
    pred_by_id, _ = _predict_horizon_by_id_with_column(
        reloaded,
        train_df,
        horizon_idx=pred_len,
        model_name=model_name,
    )
    expected = np.asarray([float(pred_by_id[s]) for s in symbols], dtype=np.float64)

    meta = {
        "model_name": model_name,
        "version": "v-parity",
        "seq_len": seq_len,
        "pred_len": pred_len,
        "checksum": _sha256_prefixed(zip_bytes),
    }
    # Pass JSON-roundtripped `nf_dataframe` (list of dicts) exactly like Modal RPC transport!
    json_rows = json.loads(json.dumps(rows))
    res = _load_serving_in_modal_container({
        "alias": model_name,
        "base_family": model_name,
        "artifact_filename": f"{model_name}.zip",
        "artifact_bytes": zip_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "by_alias": {
                model_name: {
                    "symbols": symbols,
                    "horizon_idx": pred_len,
                    "nf_dataframe": json_rows,
                }
            },
        },
    })
    assert res["loaded_ok"] is True
    assert res["loaded_via"] == "app.neuralforecast_sequence_runtime._predict_horizon_by_id_with_column"
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)


def test_parity_timexer_pt_load_checkpoint_and_predict_inputs_zero_diff() -> None:
    """CR r2 F1: TimeXer MUST call `timexer_runtime.load_checkpoint` + `predict_inputs` (0 diff)."""
    _require_deps("torch", "scipy")
    import torch

    from app.formal_feature_contract import FEATURE131_SEMANTIC
    from app.timexer_runtime import (
        ARCHITECTURE,
        OFFICIAL_COMMIT,
        load_checkpoint,
        official_model,
        predict_inputs,
    )

    torch.manual_seed(23)
    settings = {
        **ARCHITECTURE,
        "official_commit": OFFICIAL_COMMIT,
        "feature_history_schema": FEATURE131_SEMANTIC,
        "max_exogenous_staleness_sessions": 1,
    }
    model = official_model(settings, exogenous=False)
    model.eval()
    buf = io.BytesIO()
    torch.save({"state_dict": model.state_dict(), "settings": settings, "exogenous": False}, buf)
    art_bytes = buf.getvalue()
    checksum = _sha256_prefixed(art_bytes)

    rng = np.random.default_rng(107)
    symbols = ["2330", "2317"]
    raw_inputs = []
    json_inputs = []
    for _ in symbols:
        vals = rng.normal(0.0, 1.0, size=(ARCHITECTURE["seq_len"], 1)).astype(np.float32)
        mean, scale, last_price = 100.0, 5.0, 102.0
        raw_inputs.append((vals, mean, scale, last_price))
        json_inputs.append({
            "values": vals.tolist(),
            "mean": mean,
            "scale": scale,
            "last_price": last_price,
        })

    loaded_m, _ = load_checkpoint(art_bytes, expected_checksum=checksum, expected_variant="price131", device="cpu")
    expected = np.asarray(predict_inputs(loaded_m, raw_inputs, device="cpu"), dtype=np.float64).reshape(-1)

    meta = {
        "model_name": "TimeXer",
        "version": "v-parity",
        "checksum": checksum,
        "timexer": {"variant": "price131"},
    }
    res = _load_serving_in_modal_container({
        "alias": "TimeXer",
        "base_family": "TimeXer",
        "artifact_filename": "TimeXer.pt",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "by_alias": {
                "TimeXer": {
                    "symbols": symbols,
                    "timexer_inputs": json_inputs,
                }
            },
        },
    })
    assert res["loaded_ok"] is True
    assert res["weights_only_loaded"] is True
    assert res["loaded_via"] == "app.timexer_runtime.load_checkpoint+predict_inputs"
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)


def test_parity_modernnca_pt_when_merged_zero_diff() -> None:
    """CR r2 F1 + CR r3 F2: ModernNCA uses live `predict_serving_universe` with `expected_universe_symbols`
    (no fabricated `rg_universe_complete` metadata key!) and fails on incomplete universe.
    """
    _require_deps("torch", "scipy")
    if importlib.util.find_spec("app.modernnca_family") is None:
        pytest.skip("app.modernnca_family not yet merged to main (PR #720 / #815); parity test runs automatically once merged")

    import torch
    from app import modernnca_family as mf
    from app import serving_resolver

    torch.manual_seed(31)
    rng = np.random.default_rng(108)
    feat_names = [f"f{i}" for i in range(6)]
    n_rows, n_bank = 8, 8192
    x_bank = torch.from_numpy(rng.normal(0.0, 1.0, size=(n_bank, len(feat_names))).astype(np.float32))
    y_bank = torch.from_numpy(rng.normal(0.0, 1.0, size=(n_bank,)).astype(np.float32))
    x_query = rng.normal(0.0, 1.0, size=(n_rows, len(feat_names))).astype(np.float32)

    arch = {"d_block": 16, "n_blocks": 1, "dropout": 0.0, "d_embed": 8, "temperature": 1.0, "predict_batch_size": 64}
    m = mf.build_model(len(feat_names), arch)
    m.eval()
    seeds = [{"seed": 0, "state_dict": m.state_dict(), "x_bank": x_bank, "y_bank": y_bank}]
    bank_sha = mf._compute_bank_sha256(seeds)
    bundle = {
        "schema_version": mf.ARTIFACT_SCHEMA,
        "feature_names": feat_names,
        "transform_config": mf.build_transform_config(use_rg=True),
        "architecture": arch,
        "scaler": mf.fit_scaler(x_bank.numpy()),
        "target_stats": {"mean": 0.0, "std": 1.0},
        "bank_sha256": bank_sha,
        "seeds": seeds,
    }
    art_bytes, checksum = mf.serialize_artifact(bundle, metadata={})

    symbols = [f"{2300 + i:04d}" for i in range(n_rows)]
    loaded = mf.load_artifact_bytes(art_bytes, expected_checksum=checksum)
    exp_rows, _ = mf.predict_serving_universe(
        loaded,
        x_query,
        signal_date="2026-12-04",
        symbols=symbols,
        feature_names=feat_names,
        expected_universe_symbols=symbols,
        device="cpu",
    )
    expected = np.asarray([float(r["raw_score"]) for r in exp_rows], dtype=np.float64)

    # Real metadata only (NO fabricated `rg_universe_complete` key!; complete PR #815 ModernNCA fields for controller blocker).
    meta = {
        "model_name": "ModernNCA",
        "version": "v-parity",
        "checksum": checksum,
        "target_semantic_version": serving_resolver.LABEL_SCHEMA_VERSION,
        "artifact_schema": mf.ARTIFACT_SCHEMA,
        "input_contract_version": mf.INPUT_CONTRACT_VERSION,
        "transform_config": bundle["transform_config"],
        "feature_names": feat_names,
        "bank_sha256": bank_sha,
        "n_seeds": len(seeds),
    }
    req = {
        "alias": "ModernNCA",
        "base_family": "ModernNCA",
        "artifact_filename": "ModernNCA.pt",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "expected_universe_symbols": symbols,
            "feature_names": feat_names,
            "features": x_query.tolist(),
        },
    }
    res = _load_serving_in_modal_container(req)
    assert res["loaded_ok"] is True
    assert res["weights_only_loaded"] is True
    assert res["loaded_via"] == "app.modernnca_family.load_artifact_bytes+predict_serving_universe"
    assert res["invariants"]["bank_rows"] == 8192
    assert res["invariants"]["bank_sha256"] == bank_sha
    assert res["invariants"]["rg_universe_complete"] is True
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)

    expected_image_id = resolve_verified_image_id(repo_root=REPO_ROOT)
    v3_errs = _check_v3_type_invariants(
        resolve_model_type_spec("ModernNCA"),
        {**res, "ephemeral_only": True, "deployed": False, "image_id": expected_image_id},
        expected_image_id=expected_image_id,
    )
    assert v3_errs == [], f"ModernNCA V3 invariants must pass cleanly, got {v3_errs}"

    # Mutation: incomplete serving universe MUST raise `variant_rg_universe_incomplete`!
    incomplete_req = {
        **req,
        "fixture_payload": {
            **req["fixture_payload"],
            "expected_universe_symbols": [*symbols, "9999"],
        },
    }
    with pytest.raises(ValueError, match="variant_rg_universe_incomplete"):
        _load_serving_in_modal_container(incomplete_req)

    # CR r4 F6 Mutation: missing `expected_universe_symbols` or `min_universe_size=1` MUST FAIL CLOSED!
    no_exp_fx = dict(req["fixture_payload"])
    no_exp_fx.pop("expected_universe_symbols")
    with pytest.raises(ValueError, match="serving_fixture_expected_universe_symbols_missing"):
        _load_serving_in_modal_container({**req, "fixture_payload": no_exp_fx})

    tiny_min_req = {**req, "fixture_payload": {**req["fixture_payload"], "min_universe_size": 1}}
    with pytest.raises(ValueError, match="serving_fixture_min_universe_size_below_expected"):
        _load_serving_in_modal_container(tiny_min_req)


@pytest.mark.parametrize("alias,target_mode", [("MASTER", "5d"), ("MASTER_RESID3", "resid3")])
def test_parity_master_pt_when_merged_zero_diff(alias: str, target_mode: str) -> None:
    """CR r2 F1 + CR r3 F2: MASTER/MASTER_RESID3 use `load_artifact_bytes` + `predict_serving_universe`
    and real `artifact_variant_metadata` for MASTER_RESID3; skip cleanly until merged.
    """
    _require_deps("torch", "scipy")
    if importlib.util.find_spec("app.master_family") is None:
        pytest.skip("app.master_family not yet merged to main (PR #721 / #815); parity test runs automatically once merged")

    import torch
    from app import master_family as mmf
    from app import serving_resolver
    from app.variant_challengers import artifact_variant_metadata

    torch.manual_seed(41)
    rng = np.random.default_rng(109)
    channels = list(mmf.master_channels())
    n_syms, seq_len, n_ch = 5, 20, len(channels)
    arch = mmf._arch_config({
        "c_in": n_ch,
        "m_dim": 16,
        "d_model": 16,
        "nhead": 2,
        "seq_len": seq_len,
        "dropout": 0.0,
        "gate_mode": "mkt16",
        "target": target_mode,
    })
    m = mmf.build_model(arch)
    m.eval()
    mkt_tr = rng.normal(0.0, 1.0, size=(12, 16)).astype(np.float32)
    bundle = {
        "schema_version": mmf.ARTIFACT_SCHEMA,
        "channels": channels,
        "gate_mode": "mkt16",
        "target": target_mode,
        "mkt16_columns": mmf.mkt16_feature_names(),
        "architecture": arch,
        "mkt_scaler": mmf.fit_mkt_scaler(mkt_tr),
        "seeds": [{"seed": 0, "state_dict": m.state_dict()}],
    }
    art_bytes, checksum = mmf.serialize_artifact(bundle, metadata={})

    symbols = [f"{2300 + i:04d}" for i in range(n_syms)]
    x_seq = rng.normal(0.0, 1.0, size=(n_syms, seq_len, n_ch)).astype(np.float32)
    mkt16_vec = rng.normal(0.0, 1.0, size=(16,)).astype(np.float32)
    serving_window = {"signal_date": "2026-12-04", "symbols": symbols, "x_seq": x_seq}

    loaded = mmf.load_artifact_bytes(art_bytes, expected_checksum=checksum)
    exp_rows, _ = mmf.predict_serving_universe(loaded, serving_window, mkt16_vec=mkt16_vec, device="cpu")
    expected = np.asarray([float(r["raw_score"]) for r in exp_rows], dtype=np.float64)

    meta: dict[str, Any] = {
        "model_name": alias,
        "version": "v-parity",
        "checksum": checksum,
        "target_semantic_version": serving_resolver.LABEL_SCHEMA_VERSION,
        "artifact_schema": mmf.ARTIFACT_SCHEMA,
        "input_contract_version": mmf.INPUT_CONTRACT_VERSION,
        "channels": channels,
        "seq_len": seq_len,
        "gate_mode": "mkt16",
        "target": target_mode,
        "n_seeds": len(bundle["seeds"]),
    }
    if alias == "MASTER_RESID3":
        meta["variant_challenger"] = artifact_variant_metadata({
            "alias": "MASTER_RESID3",
            "model": "MASTER",
            "variant": "resid3",
            "data_transform": "label_resid3",
            "receipt": {"transform": "label_resid3", "rows_in": 100, "rows_out": 95},
        })
    res = _load_serving_in_modal_container({
        "alias": alias,
        "base_family": "MASTER",
        "artifact_filename": f"{alias}.pt",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "by_alias": {
                alias: {
                    "symbols": symbols,
                    "serving_window": {
                        "signal_date": "2026-12-04",
                        "symbols": symbols,
                        "x_seq": x_seq.tolist(),
                    },
                    "mkt16_vec": mkt16_vec.tolist(),
                }
            },
        },
    })
    assert res["loaded_ok"] is True
    assert res["weights_only_loaded"] is True
    assert res["loaded_via"] == "app.master_family.load_artifact_bytes+predict_serving_universe"
    assert res["invariants"]["artifact_schema"] == "torch_master_v1"
    assert res["invariants"]["panel_contract"] == "master-panel28-t20-v1"
    assert res["invariants"]["history_sessions"] == 20
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)

    expected_image_id = resolve_verified_image_id(repo_root=REPO_ROOT)
    v3_errs = _check_v3_type_invariants(
        resolve_model_type_spec(alias),
        {**res, "ephemeral_only": True, "deployed": False, "image_id": expected_image_id},
        expected_image_id=expected_image_id,
    )
    assert v3_errs == [], f"{alias} V3 invariants must pass cleanly, got {v3_errs}"


@pytest.mark.parametrize(
    "alias,variant,data_transform,pool_name,is_h20",
    [
        ("LightGBM_NOTECH", "notech", "market_block:mkt16+feature_pool:notech38+daily_rank_gauss", "notech38", False),
        ("LightGBM_CHIPFUND", "chipfund", "market_block:mkt16+feature_pool:chipfund21+daily_rank_gauss", "chipfund21", False),
        (
            "LightGBM_H20",
            "h20",
            "label_horizon:20+market_block:mkt16+feature_pool:all131+daily_rank_gauss",
            "all131",
            True,
        ),
    ],
)
def test_parity_lightgbm_rg_variants_and_h20_when_merged_zero_diff(
    alias: str,
    variant: str,
    data_transform: str,
    pool_name: str,
    is_h20: bool,
) -> None:
    """CR r3 F2: LightGBM RG variants run live `variant_challengers.serving_transform_batch` with
    `expected_universe_symbols` on pre-transform raw features, pass `_check_v3_type_invariants`, and fail
    with `variant_rg_universe_incomplete` when a universe symbol is missing; skips cleanly until PR #736/#815 merges.
    """
    from app import variant_challengers as vc

    if not hasattr(vc, "serving_transform_batch"):
        pytest.skip(
            "app.variant_challengers.serving_transform_batch not yet merged to main (PR #736 / #815); "
            "parity test runs automatically once merged"
        )
    _require_deps("lightgbm", "scipy", allow_oserror_local=True)

    import lightgbm as lgb
    from app import serving_resolver
    from app.formal_feature_contract import FEATURES131
    from app.market_conditioner import BLOCK_SCHEMA, _block_sha, _declared, arm_columns, conditioner_for_arm

    rng = np.random.default_rng(205)
    n_rows = 24
    raw_names = list(FEATURES131)
    x_raw = rng.normal(0.0, 1.0, size=(n_rows, len(raw_names))).astype(np.float64)
    symbols = [f"{2300 + i:04d}" for i in range(n_rows)]
    signal_date = "2026-12-04"

    add_cols, _drop = arm_columns("mkt16")
    declared = _declared()
    by_source: dict[str, list[str]] = {}
    for col in add_cols:
        by_source.setdefault(str(declared[col]["block"]), []).append(col)
    blocks: dict[str, Any] = {}
    for src_name, cols in by_source.items():
        vals = {signal_date: [float(0.1 * (i + 1)) for i in range(len(cols))]}
        blocks[src_name] = {
            "schema_version": BLOCK_SCHEMA,
            "block": src_name,
            "columns": cols,
            "values": vals,
            "block_sha256": _block_sha(cols, vals),
        }
    conditioner, cond_err = conditioner_for_arm("mkt16", blocks)
    assert cond_err is None and conditioner is not None

    x_tx, tx_names, tx_rec = vc.serving_transform_batch(
        alias,
        x_raw,
        raw_names,
        signal_date=signal_date,
        symbols=symbols,
        conditioner=conditioner,
        expected_universe_symbols=symbols,
    )
    y = (x_tx[:, 0] * 0.5 - x_tx[:, 1] * 0.3).astype(np.float64)
    booster = lgb.train(
        {"objective": "regression", "num_leaves": 4, "min_data_in_leaf": 2, "verbose": -1, "seed": 42, "num_threads": 1},
        lgb.Dataset(x_tx.astype(np.float32), label=y),
        num_boost_round=4,
    )
    art_bytes = booster.model_to_string().encode("utf-8")
    expected = np.asarray(booster.predict(x_tx.astype(np.float32)), dtype=np.float64).reshape(-1)

    step_receipts: list[dict[str, Any]] = []
    if is_h20:
        step_receipts.append({
            "transform": "label_horizon:20",
            "horizon": 20,
            "rows_in": n_rows,
            "rows_out": n_rows,
            "label_known_date_max": "2026-12-04",
        })
    step_receipts.extend([
        {"transform": "market_block:mkt16", "arm": "mkt16", "rows_in": n_rows, "rows_out": n_rows},
        {"transform": f"feature_pool:{pool_name}", "pool": pool_name},
        {"transform": "daily_rank_gauss", "rows_in": n_rows, "rows_out": n_rows},
    ])
    meta = {
        "model_name": alias,
        "version": "v-parity",
        "checksum": _sha256_prefixed(art_bytes),
        "target_semantic_version": serving_resolver.LABEL_SCHEMA_VERSION,
        "feature_names": list(tx_names),
        "variant_challenger": vc.artifact_variant_metadata({
            "alias": alias,
            "model": "LightGBM",
            "variant": variant,
            "data_transform": data_transform,
            "receipt": {
                "transform": data_transform,
                "steps": data_transform.split("+"),
                "rows_in": n_rows,
                "rows_out": n_rows,
                "feature_names": list(tx_names),
                "step_receipts": step_receipts,
            },
        }),
    }
    req = {
        "alias": alias,
        "base_family": "LightGBM",
        "requires_rg_transform_checks": True,
        "artifact_filename": f"{alias}.txt",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": signal_date,
            "symbols": symbols,
            "expected_universe_symbols": symbols,
            "feature_names": raw_names,
            "features": x_raw.tolist(),
            "conditioner": conditioner,
        },
    }
    res = _load_serving_in_modal_container(req)
    assert res["loaded_ok"] is True
    assert res["loaded_via"].startswith("app.variant_challengers.serving_transform_batch+")
    assert res["invariants"]["transform_receipt_verified"] is True
    assert res["invariants"]["rg_universe_complete"] is True
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)

    expected_image_id = resolve_verified_image_id(repo_root=REPO_ROOT)
    v3_errs = _check_v3_type_invariants(
        resolve_model_type_spec(alias),
        {**res, "ephemeral_only": True, "deployed": False, "image_id": expected_image_id},
        expected_image_id=expected_image_id,
    )
    assert v3_errs == [], f"{alias} V3 invariants must pass cleanly, got {v3_errs}"

    # Mutation: missing universe symbol -> MUST raise `variant_rg_universe_incomplete`!
    incomplete_req = {
        **req,
        "fixture_payload": {
            **req["fixture_payload"],
            "expected_universe_symbols": [*symbols, "9999"],
        },
    }
    with pytest.raises(ValueError, match="variant_rg_universe_incomplete"):
        _load_serving_in_modal_container(incomplete_req)

    # CR r4 F6 Mutation: missing `expected_universe_symbols` or `min_universe_size=1` MUST FAIL CLOSED!
    no_exp_fx = dict(req["fixture_payload"])
    no_exp_fx.pop("expected_universe_symbols")
    with pytest.raises(ValueError, match="serving_fixture_expected_universe_symbols_missing"):
        _load_serving_in_modal_container({**req, "fixture_payload": no_exp_fx})

    tiny_min_req = {**req, "fixture_payload": {**req["fixture_payload"], "min_universe_size": 1}}
    with pytest.raises(ValueError, match="serving_fixture_min_universe_size_below_expected"):
        _load_serving_in_modal_container(tiny_min_req)


@pytest.mark.parametrize("alias,arm,expected_fc", [("ExtraTrees_MKT16O", "mkt16o", 145), ("ExtraTrees_MKT18O", "mkt18o", 147)])
def test_v3_invariants_official_flow_artifact_conditioner_metadata_when_merged(
    alias: str,
    arm: str,
    expected_fc: int,
) -> None:
    """CR r3 F2: Official flow ExtraTrees_MKT16O/18O use real `artifact_conditioner_metadata` and pass V3 invariants."""
    _require_deps("sklearn", "scipy")
    from app import serving_resolver
    from app.market_conditioner import arm_feature_names, load_contract
    from app.market_conditioner_release import artifact_conditioner_metadata

    if arm not in (load_contract().get("arms") or {}):
        pytest.skip(
            f"market_conditioner arm {arm!r} not yet merged to main (PR #801 / #815); "
            "runs automatically once merged"
        )

    from sklearn.ensemble import ExtraTreesRegressor
    from app.extratrees_npz import save_extratrees_npz

    names = arm_feature_names(arm)
    assert len(names) == expected_fc
    rng = np.random.default_rng(206)
    n_rows = 10
    x = rng.normal(0.0, 1.0, size=(n_rows, expected_fc)).astype(np.float32)
    y = (x[:, 0] * 0.4 + x[:, -1] * 0.2).astype(np.float64)
    model = ExtraTreesRegressor(n_estimators=3, max_depth=3, random_state=42, n_jobs=1).fit(x, y)
    art_bytes = save_extratrees_npz(model)

    names_sha = hashlib.sha256(json.dumps(list(names), separators=(",", ":")).encode("utf-8")).hexdigest()
    mc_block = artifact_conditioner_metadata({
        "alias": alias,
        "model": "ExtraTrees",
        "arm": arm,
        "receipt": {"arm": arm, "feature_names_sha256": names_sha},
    })
    meta = {
        "model_name": alias,
        "version": "v-parity",
        "checksum": _sha256_prefixed(art_bytes),
        "target_semantic_version": serving_resolver.LABEL_SCHEMA_VERSION,
        "feature_names": list(names),
        "market_conditioner": mc_block,
    }
    symbols = [f"{2300 + i:04d}" for i in range(n_rows)]
    res = _load_serving_in_modal_container({
        "alias": alias,
        "base_family": "ExtraTrees",
        "artifact_filename": f"{alias}.npz",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "feature_names": list(names),
            "features": x.tolist(),
        },
    })
    assert res["loaded_ok"] is True
    expected_image_id = resolve_verified_image_id(repo_root=REPO_ROOT)
    v3_errs = _check_v3_type_invariants(
        resolve_model_type_spec(alias),
        {**res, "ephemeral_only": True, "deployed": False, "image_id": expected_image_id},
        expected_image_id=expected_image_id,
    )
    assert v3_errs == [], f"{alias} V3 invariants must pass cleanly, got {v3_errs}"


def test_cr_r3_f1_isolated_container_patchtst_requires_feature_registry_mount(tmp_path: Path) -> None:
    """CR r3 F1 (Layer 1 + Layer 2): PatchTST (`app.features` -> `formal137_registry`) runs inside a staged
    container directory containing ONLY `build_modal_image_mounts` + `scripts` (NO `ml-controller/`),
    passes with 0 diff, and turns RED (`formal137_registry_unavailable`) when `data/feature_registry` is dropped!
    """
    _require_deps("torch", "neuralforecast", "safetensors", "pandas", "scipy", "polars")
    import pandas as pd
    import torch
    from neuralforecast import NeuralForecast
    from neuralforecast.models import PatchTST

    from app.neuralforecast_sequence_runtime import _predict_horizon_by_id_with_column
    from app.nf_artifact_safe import load_nf_artifact_safe, serialize_nf_safetensors_zip

    torch.manual_seed(19)
    rng = np.random.default_rng(119)
    symbols = ["2330", "2317", "2454"]
    seq_len, pred_len = 8, 2
    rows: list[dict[str, Any]] = []
    for s_i, sym in enumerate(symbols):
        for t in range(16):
            rows.append({"unique_id": sym, "ds": int(t), "y": float(100.0 + s_i * 4.0 + t * 0.3 + rng.normal(0.0, 0.1))})
    train_df = pd.DataFrame(rows)

    nf = NeuralForecast(
        models=[
            PatchTST(
                h=pred_len,
                input_size=seq_len,
                patch_len=4,
                stride=2,
                hidden_size=8,
                n_heads=2,
                encoder_layers=1,
                max_steps=1,
                batch_size=3,
                random_seed=42,
                accelerator="cpu",
                devices=1,
                enable_progress_bar=False,
                enable_model_summary=False,
                logger=False,
            )
        ],
        freq=1,
    )
    nf.fit(df=train_df)
    zip_bytes = serialize_nf_safetensors_zip(nf)
    reloaded = load_nf_artifact_safe(zip_bytes)
    pred_by_id, _ = _predict_horizon_by_id_with_column(reloaded, train_df, horizon_idx=pred_len, model_name="PatchTST")
    expected = np.asarray([float(pred_by_id[s]) for s in symbols], dtype=np.float64)

    meta = {
        "model_name": "PatchTST",
        "version": "v-stage",
        "seq_len": seq_len,
        "pred_len": pred_len,
        "checksum": _sha256_prefixed(zip_bytes),
    }
    payload = {
        "alias": "PatchTST",
        "base_family": "PatchTST",
        "artifact_filename": "PatchTST.zip",
        "artifact_bytes": zip_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "by_alias": {"PatchTST": {"symbols": symbols, "horizon_idx": pred_len, "nf_dataframe": json.loads(json.dumps(rows))}},
        },
    }

    stage_root = tmp_path / "container_stage"
    stage_root.mkdir(parents=True, exist_ok=True)
    shutil.copytree(
        REPO_ROOT / "scripts",
        stage_root / "scripts",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache"),
    )
    mounts = build_modal_image_mounts(REPO_ROOT)
    for local_dir, remote_path in mounts:
        rel = remote_path.removeprefix("/root/").lstrip("/")
        shutil.copytree(
            local_dir,
            stage_root / rel,
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache"),
        )
    assert not (stage_root / "ml-controller").exists()
    assert not (stage_root / "ml-service").exists()

    payload_file = tmp_path / "patchtst_payload.pkl"
    result_file = tmp_path / "patchtst_result.pkl"
    payload_file.write_bytes(pickle.dumps(payload))

    def _run_in_stage(root_dir: Path) -> subprocess.CompletedProcess[str]:
        if result_file.exists():
            result_file.unlink()
        code = (
            "import pickle, sys\n"
            "from scripts.r33_colab.rehearsal.modal_container_worker import _load_serving_in_modal_gpu\n"
            "assert 'scripts.r33_colab.verify_publish' not in sys.modules\n"
            f"payload = pickle.loads(open({str(payload_file)!r}, 'rb').read())\n"
            "res = _load_serving_in_modal_gpu(payload)\n"
            f"open({str(result_file)!r}, 'wb').write(pickle.dumps(res))\n"
        )
        env = dict(os.environ)
        env["PYTHONPATH"] = str(root_dir)
        return subprocess.run([sys.executable, "-c", code], cwd=str(root_dir), env=env, capture_output=True, text=True, timeout=90)

    # 1. Full staged container -> PASS with 0 diff!
    proc_ok = _run_in_stage(stage_root)
    assert proc_ok.returncode == 0, f"Staged PatchTST container failed:\nSTDOUT:\n{proc_ok.stdout}\nSTDERR:\n{proc_ok.stderr}"
    res_ok = pickle.loads(result_file.read_bytes())
    assert res_ok["loaded_ok"] is True
    np.testing.assert_allclose(res_ok["forward_output"]["raw_scores"], expected, rtol=0.0, atol=0.0)

    # 2. Drop `data/feature_registry` -> MUST turn RED with `formal137_registry_unavailable`!
    mut_no_reg = tmp_path / "mut_no_reg"
    shutil.copytree(stage_root, mut_no_reg)
    shutil.rmtree(mut_no_reg / "data" / "feature_registry")
    proc_no_reg = _run_in_stage(mut_no_reg)
    assert proc_no_reg.returncode != 0
    assert "formal137_registry_unavailable" in proc_no_reg.stderr


def test_cr_r4_f1_verify_container_mounts_permission_error_raises_registry_unavailable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r4 F1: When `Path.is_file()` raises `PermissionError` (e.g., non-root CI runner probing restricted path),
    `_verify_container_mounts` MUST raise `RuntimeError` with `formal137_registry_unavailable`, NOT `PermissionError`!
    """
    from scripts.r33_colab.rehearsal.modal_container_worker import _verify_container_mounts

    def _deny_is_file(self: Path) -> bool:
        raise PermissionError(13, "Permission denied", str(self))

    monkeypatch.setattr(Path, "is_file", _deny_is_file)
    with pytest.raises(RuntimeError, match="formal137_registry_unavailable"):
        _verify_container_mounts(tmp_path)


def test_real_modal_app_zero_function_collision_and_gpu_tabm_weights_only_isolated(tmp_path: Path) -> None:
    """CR r2 F4 + F1: Run real `modal.App` zero-collision check + real TabM GPU forward in isolated subprocess."""
    _require_deps("torch", "tabm", "modal", "scipy")
    script = f"""
from contextlib import contextmanager
import hashlib, io, json, warnings
from pathlib import Path
import numpy as np
import torch
import modal

from app.tabm_batch_runtime import TabMArtifact, _build_tabm_ranker, predict_tabm_scores
from app.tabm_output_contract import MEMBER_CONTRACT
from scripts.r33_colab.rehearsal.modal_ephemeral_loader import (
    CPU_FUNCTION_NAME,
    GPU_FUNCTION_NAME,
    _load_serving_in_modal_cpu,
    _load_serving_in_modal_gpu,
    compute_modal_cost_usd,
    resolve_verified_image_id,
    run_ephemeral_modal_load,
)

repo_root = Path({str(REPO_ROOT)!r})
work = Path({str(tmp_path)!r})

# 1. Real local modal.App construction (NO .run(), NO network): prove ZERO function name collision!
image_id = resolve_verified_image_id(repo_root=repo_root)
real_app = modal.App("stockvision-r33-ephemeral-collision-test")
dep_image = modal.Image.from_id(image_id)
with warnings.catch_warnings(record=True) as caught:
    warnings.simplefilter("always")
    cpu_h = real_app.function(name=CPU_FUNCTION_NAME, image=dep_image, cpu=2, timeout=300)(_load_serving_in_modal_cpu)
    gpu_h = real_app.function(name=GPU_FUNCTION_NAME, image=dep_image, gpu="L4", cpu=2, timeout=300)(_load_serving_in_modal_gpu)
collisions = [w for w in caught if "collision" in str(w.message).lower() or "overrid" in str(w.message).lower()]
assert collisions == [], f"Unexpected collision warnings: {{collisions}}"
assert cpu_h is not gpu_h
assert CPU_FUNCTION_NAME in repr(cpu_h)
assert GPU_FUNCTION_NAME in repr(gpu_h)

# 2. Real TabM .pt checkpoint routed to GPU function + loaded via weights_only=True + real predict_tabm_scores!
torch.manual_seed(42)
rng = np.random.default_rng(42)
n_rows, n_feat = 10, 4
x = rng.normal(0.0, 1.0, size=(n_rows, n_feat)).astype(np.float32)
arch = {{"type": "tabm", "n_features": n_feat}}
meta = {{
    "model_name": "TabM",
    "version": "v-test",
    "output_contract": MEMBER_CONTRACT,
    "architecture": arch,
    "feature_names": [f"f{{i}}" for i in range(n_feat)],
}}
model = _build_tabm_ranker(arch, meta)
model.eval()
expected_preds = np.asarray(
    predict_tabm_scores(TabMArtifact(model=model, metadata=meta, source_path="TabM.pt", version="v-test"), features=x),
    dtype=np.float64,
).reshape(-1)

buf = io.BytesIO()
torch.save({{"architecture": arch, "state_dict": model.state_dict(), "metadata": meta}}, buf)
pt_bytes = buf.getvalue()
meta["checksum"] = "sha256:" + hashlib.sha256(pt_bytes).hexdigest()

in_dir = work / "torch_in"
(in_dir / "artifacts").mkdir(parents=True, exist_ok=True)
(in_dir / "artifacts" / "TabM.pt").write_bytes(pt_bytes)
(in_dir / "artifacts" / "TabM.meta.json").write_text(json.dumps(meta), encoding="utf-8")
symbols = [f"{{2300 + i:04d}}" for i in range(n_rows)]
(in_dir / "load_manifest.json").write_text(json.dumps({{
    "artifacts": {{
        "TabM": {{
            "artifact_path": "artifacts/TabM.pt",
            "metadata_path": "artifacts/TabM.meta.json",
            "estimated_cost_usd": 0.40,
        }}
    }},
    "serving_fixture": {{
        "as_of": "2026-12-04",
        "symbols": symbols,
        "feature_names": [f"f{{i}}" for i in range(n_feat)],
        "features": x.tolist(),
    }},
}}), encoding="utf-8")

class _Img:
    def env(self, _m): return self
    def add_local_dir(self, _l, *, remote_path): return self

class _App:
    def __init__(self, _n):
        self.fns = []
        self.called = []
    @contextmanager
    def run(self): yield
    def function(self, **kw):
        def _dec(fn):
            name = kw.get("name") or fn.__name__
            assert name not in self.fns
            self.fns.append(name)
            class _H:
                def remote(_self, p):
                    self.called.append(name)
                    return fn(p)
            return _H()
        return _dec

class _Mod:
    class Image:
        @staticmethod
        def from_id(_id): return _Img()
    def __init__(self): self.app = None
    def App(self, n):
        self.app = _App(n)
        return self.app

fake = _Mod()
out_dir = work / "torch_out"
rec = run_ephemeral_modal_load(
    input_dir=in_dir,
    output_dir=out_dir,
    card_id="704",
    candidates=("TabM",),
    live_sha="a" * 40,
    repo_root=repo_root,
    modal_module=fake,
)
assert fake.app.called == [GPU_FUNCTION_NAME]
fwd = json.loads((out_dir / "modal_forward" / "TabM.json").read_text(encoding="utf-8"))
np.testing.assert_allclose(fwd["raw_scores"], expected_preds, rtol=0.0, atol=0.0)
r_tabm = rec["receipts"]["TabM"]
assert r_tabm["weights_only_loaded"] is True
assert r_tabm["cost_usd"] == compute_modal_cost_usd(elapsed_s=r_tabm["elapsed_s"], requires_gpu=True)
assert r_tabm["cost_usd"] < 0.05
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = f"{REPO_ROOT}:{REPO_ROOT / 'ml-controller'}:{REPO_ROOT / 'ml-service'}"
    proc = subprocess.run(
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert proc.returncode == 0, f"Isolated modal/torch parity check failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"


def test_card704_a100_trained_torch_checkpoints_load_on_l4_with_volume_and_mixed_counts(tmp_path: Path) -> None:
    """Card #704: Real A100-trained PyTorch checkpoints (TabM + TimeXer) load on Modal L4 (`--gpu-type L4`)
    with per-model `by_alias` stock lists, Volume transport for TimeXer's large fixture, weights_only=True,
    exact bit-for-bit forward parity, and L4 billing — using strictly fake Modal objects & synthetic symbols.
    """
    _require_deps("torch", "tabm", "scipy")
    from contextlib import contextmanager
    import torch

    from app.formal_feature_contract import FEATURE131_SEMANTIC
    from app.tabm_batch_runtime import TabMArtifact, _build_tabm_ranker, predict_tabm_scores
    from app.tabm_output_contract import MEMBER_CONTRACT
    from app.timexer_runtime import (
        ARCHITECTURE as TIMEXER_ARCH,
        OFFICIAL_COMMIT as TIMEXER_COMMIT,
        load_checkpoint as load_timexer_checkpoint,
        official_model as build_timexer_model,
        predict_inputs as predict_timexer_inputs,
    )
    from scripts.r33_colab.rehearsal.modal_container_worker import _compute_rank_scores
    from scripts.r33_colab.rehearsal.modal_ephemeral_loader import (
        GPU_FUNCTION_NAME,
        MODAL_L4_GPU_USD_PER_HOUR,
        compute_modal_cost_usd,
        run_ephemeral_modal_load,
    )
    from scripts.r33_colab.verify_publish.compare import GRADE_EXACT, compare_arrays, load_array_payload

    torch.manual_seed(704)
    rng = np.random.default_rng(704)

    # 1. Build real A100-trained TabM checkpoint (12 synthetic stocks)
    tabm_syms = [f"SYNA{i:04d}" for i in range(1, 13)]
    n_feat = 5
    x_tabm = rng.normal(0.0, 1.0, size=(len(tabm_syms), n_feat)).astype(np.float32)
    tabm_arch = {"type": "tabm", "n_features": n_feat}
    tabm_meta: dict[str, Any] = {
        "model_name": "TabM",
        "version": "v-a100-fullfit",
        "output_contract": MEMBER_CONTRACT,
        "architecture": tabm_arch,
        "feature_names": [f"f{i}" for i in range(n_feat)],
        "training_hardware": {
            "gpu_name": "NVIDIA A100-SXM4-40GB",
            "gpu_type": "A100",
            "producer_runtime": "colab",
        },
    }
    tabm_model = _build_tabm_ranker(tabm_arch, tabm_meta)
    tabm_model.eval()
    expected_tabm = np.asarray(
        predict_tabm_scores(
            TabMArtifact(model=tabm_model, metadata=tabm_meta, source_path="TabM.pt", version="v-a100-fullfit"),
            features=x_tabm,
        ),
        dtype=np.float64,
    ).reshape(-1)
    tabm_buf = io.BytesIO()
    torch.save(
        {
            "state_dict": tabm_model.state_dict(),
            "architecture": tabm_arch,
            "metadata": tabm_meta,
            "training_gpu": "NVIDIA A100-SXM4-40GB",
        },
        tabm_buf,
    )
    tabm_bytes = tabm_buf.getvalue()
    tabm_meta["checksum"] = _sha256_prefixed(tabm_bytes)

    # 2. Build real A100-trained TimeXer checkpoint (8 synthetic stocks — distinct per-model count!)
    timexer_syms = tabm_syms[:8]
    tx_settings = {
        **TIMEXER_ARCH,
        "official_commit": TIMEXER_COMMIT,
        "feature_history_schema": FEATURE131_SEMANTIC,
        "max_exogenous_staleness_sessions": 1,
    }
    tx_model = build_timexer_model(tx_settings, exogenous=False)
    tx_model.eval()
    tx_buf = io.BytesIO()
    torch.save(
        {
            "state_dict": tx_model.state_dict(),
            "settings": tx_settings,
            "exogenous": False,
            "stockvision": {"training_gpu": "NVIDIA A100-SXM4-40GB", "gpu_type": "A100"},
        },
        tx_buf,
    )
    tx_bytes = tx_buf.getvalue()
    tx_checksum = _sha256_prefixed(tx_bytes)
    tx_raw_inputs = []
    tx_json_inputs = []
    for _ in timexer_syms:
        vals = rng.normal(0.0, 1.0, size=(TIMEXER_ARCH["seq_len"], 1)).astype(np.float32)
        tx_raw_inputs.append((vals, 100.0, 5.0, 102.0))
        tx_json_inputs.append({"values": vals.tolist(), "mean": 100.0, "scale": 5.0, "last_price": 102.0})
    tx_loaded, _ = load_timexer_checkpoint(tx_bytes, expected_checksum=tx_checksum, expected_variant="price131", device="cpu")
    expected_tx = np.asarray(predict_timexer_inputs(tx_loaded, tx_raw_inputs, device="cpu"), dtype=np.float64).reshape(-1)
    tx_meta = {
        "model_name": "TimeXer",
        "version": "v-a100-fullfit",
        "checksum": tx_checksum,
        "timexer": {"variant": "price131", "inference_device": "cuda"},
        "training_hardware": {
            "gpu_name": "NVIDIA A100-SXM4-40GB",
            "gpu_type": "A100",
            "producer_runtime": "colab",
        },
    }

    in_dir = tmp_path / "a100_to_l4_in"
    (in_dir / "artifacts").mkdir(parents=True, exist_ok=True)
    (in_dir / "artifacts" / "TabM.pt").write_bytes(tabm_bytes)
    (in_dir / "artifacts" / "TabM.meta.json").write_text(json.dumps(tabm_meta, sort_keys=True), encoding="utf-8")
    (in_dir / "artifacts" / "TimeXer.pt").write_bytes(tx_bytes)
    (in_dir / "artifacts" / "TimeXer.meta.json").write_text(json.dumps(tx_meta, sort_keys=True), encoding="utf-8")
    (in_dir / "load_manifest.json").write_text(
        json.dumps(
            {
                "live_sha": "a" * 40,
                "cohort_id": "c-a100-to-l4",
                "artifacts": {
                    "TabM": {
                        "artifact_path": "artifacts/TabM.pt",
                        "metadata_path": "artifacts/TabM.meta.json",
                        "estimated_cost_usd": 0.04,
                    },
                    "TimeXer": {
                        "artifact_path": "artifacts/TimeXer.pt",
                        "metadata_path": "artifacts/TimeXer.meta.json",
                        "estimated_cost_usd": 0.04,
                    },
                },
                "serving_fixture": {
                    "as_of": "2026-11-27",
                    "symbols": tabm_syms,
                    "by_alias": {
                        "TabM": {
                            "symbols": tabm_syms,
                            "feature_names": [f"f{i}" for i in range(n_feat)],
                            "features": x_tabm.tolist(),
                        },
                        "TimeXer": {
                            "symbols": timexer_syms,
                            "timexer_inputs": tx_json_inputs,
                        },
                    },
                },
            },
            sort_keys=True,
        ),
        encoding="utf-8",
    )

    vol_root = tmp_path / "fake_l4_vol"

    class _FakeImg:
        def env(self, _m): return self
        def add_local_dir(self, _l, *, remote_path): return self

    class _FakeVol:
        def __init__(self, path: Path) -> None:
            path.mkdir(parents=True, exist_ok=True)
            self.mount_path = str(path)
            self.uploaded: list[str] = []

        @contextmanager
        def batch_upload(self, *, force: bool = False):
            del force
            vol = self

            class _B:
                def put_file(self_b, local_file, remote_path):
                    dst = Path(vol.mount_path) / str(remote_path).lstrip("/")
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(Path(local_file), dst)
                    vol.uploaded.append(str(remote_path))

            yield _B()

    class _FakeApp:
        def __init__(self, _name: str) -> None:
            self.fn_kwargs: dict[str, dict[str, Any]] = {}
            self.calls: list[dict[str, Any]] = []

        def deploy(self, *a, **kw):
            raise AssertionError("deploy must never be called")

        @contextmanager
        def run(self):
            yield

        def function(self, **kw):
            def _dec(fn):
                name = str(kw.get("name") or fn.__name__)
                self.fn_kwargs[name] = dict(kw)

                class _H:
                    def remote(_self, p):
                        self.calls.append({"fn_name": name, "payload": dict(p)})
                        return fn(p)

                return _H()

            return _dec

    class _FakeMod:
        class Image:
            @staticmethod
            def from_id(_id): return _FakeImg()

        class Volume:
            @staticmethod
            @contextmanager
            def ephemeral():
                vol = _FakeVol(vol_root)
                yield vol

        def __init__(self) -> None:
            self.app: _FakeApp | None = None

        def App(self, name: str) -> _FakeApp:
            self.app = _FakeApp(name)
            return self.app

    fake_modal = _FakeMod()
    out_dir = tmp_path / "a100_to_l4_out"
    # Set rpc_payload_max_bytes=4096 so TabM (~1.5 KB) goes inline sliced and TimeXer (~15+ KB) goes via Modal Volume!
    receipt = run_ephemeral_modal_load(
        input_dir=in_dir,
        output_dir=out_dir,
        card_id="704",
        candidates=("TabM", "TimeXer"),
        gpu_type="L4",
        prior_spent_usd=0.10,
        rpc_payload_max_bytes=4096,
        repo_root=REPO_ROOT,
        modal_module=fake_modal,
    )

    assert fake_modal.app is not None
    assert fake_modal.app.fn_kwargs[GPU_FUNCTION_NAME]["gpu"] == "L4"
    assert [c["fn_name"] for c in fake_modal.app.calls] == [GPU_FUNCTION_NAME, GPU_FUNCTION_NAME]

    # Verify per-alias isolation & Volume transport for TimeXer.
    tabm_call, tx_call = fake_modal.app.calls
    assert set(tabm_call["payload"]["fixture_payload"]["by_alias"].keys()) == {"TabM"}
    assert "fixture_payload" not in tx_call["payload"]
    assert str(tx_call["payload"].get("fixture_volume_path") or "").endswith(".fixture.json.gz")

    # Verify receipt fields: L4 serving, per-model stock counts, weights_only=True, L4 billing, prior spend!
    assert receipt["gpu_type"] == "L4"
    assert receipt["prior_spent_usd"] == pytest.approx(0.10)
    assert receipt["serving_fixture_row_counts"] == {"TabM": 12, "TimeXer": 8}
    r_tabm = receipt["receipts"]["TabM"]
    r_tx = receipt["receipts"]["TimeXer"]
    assert r_tabm["gpu_type"] == "L4" and r_tabm["compute_tier"] == "gpu_l4"
    assert r_tx["gpu_type"] == "L4" and r_tx["compute_tier"] == "gpu_l4"
    assert r_tabm["weights_only_loaded"] is True and r_tx["weights_only_loaded"] is True
    assert r_tabm["expected_row_count"] == 12 and r_tabm["expected_symbols"] == tabm_syms
    assert r_tx["expected_row_count"] == 8 and r_tx["expected_symbols"] == timexer_syms
    assert r_tx["fixture_transport"] == "modal_volume"
    assert r_tabm["cost_usd"] == compute_modal_cost_usd(elapsed_s=r_tabm["elapsed_s"], requires_gpu=True, gpu_type="L4")
    assert compute_modal_cost_usd(elapsed_s=3600.0, requires_gpu=True, gpu_type="L4") == pytest.approx(MODAL_L4_GPU_USD_PER_HOUR)

    # Verify bit-for-bit Grade E parity against A100-trained reference predictions!
    tabm_fwd = json.loads((out_dir / "modal_forward" / "TabM.json").read_text(encoding="utf-8"))
    tx_fwd = json.loads((out_dir / "modal_forward" / "TimeXer.json").read_text(encoding="utf-8"))
    np.testing.assert_allclose(tabm_fwd["raw_scores"], expected_tabm, rtol=0.0, atol=0.0)
    np.testing.assert_allclose(tx_fwd["raw_scores"], expected_tx, rtol=0.0, atol=0.0)

    # Verify compare_arrays Grade E between Colab forward and Modal L4 forward.
    colab_dir = tmp_path / "colab_ref"
    colab_dir.mkdir(parents=True, exist_ok=True)
    for alias, syms, scores in (("TabM", tabm_syms, expected_tabm), ("TimeXer", timexer_syms, expected_tx)):
        (colab_dir / f"{alias}.json").write_text(
            json.dumps({
                "dates": ["2026-11-27"] * len(syms),
                "symbols": syms,
                "raw_scores": scores.tolist(),
                "rank_scores": _compute_rank_scores(scores).tolist(),
            }),
            encoding="utf-8",
        )
        rep = compare_arrays(
            load_array_payload(colab_dir / f"{alias}.json", legacy=False),
            load_array_payload(out_dir / "modal_forward" / f"{alias}.json", legacy=False),
        )
        assert rep.grade == GRADE_EXACT
