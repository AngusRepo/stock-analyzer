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
import subprocess
import sys
from typing import Any

import numpy as np
import pytest

from scripts.r33_colab.rehearsal.modal_ephemeral_loader import (
    _load_serving_in_modal_container,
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
    _require_deps("torch", "scipy")
    from datetime import date, timedelta
    import torch

    from app import alstm_family as fam

    torch.manual_seed(11)
    rng = np.random.default_rng(105)
    symbols = ["2330", "2317", "2454", "2412"]
    n_days = 65
    start = date(2026, 9, 1)
    cal_days = [(start + timedelta(days=i)).isoformat() for i in range(n_days)]
    signal_date = cal_days[-1]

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
    }
    meta: dict[str, Any] = {
        "model_name": "ALSTM",
        "version": "v-parity",
        "artifact_schema": fam.ARTIFACT_SCHEMA,
        "architecture": arch,
        "input_normalization": norm_stats,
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

    expected_rows, _ = fam.predict_payloads(model, norm_stats, payloads, signal_date=signal_date, device="cpu")
    expected = np.asarray([float(r["raw_score"]) for r in expected_rows], dtype=np.float64)

    # Sanity check: wrong (identity) normalization changes output significantly.
    id_norm = {"median": [0.0] * 360, "scale": [1.0] * 360}
    unnorm_rows, _ = fam.predict_payloads(model, id_norm, payloads, signal_date=signal_date, device="cpu")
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
                }
            },
        },
    })
    assert res["loaded_ok"] is True
    assert res["loaded_via"] == "app.alstm_family.predict_payloads"
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)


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
    """CR r2 F1: ModernNCA uses `load_artifact_bytes` + `predict_bundle`; skips cleanly until merged on main."""
    _require_deps("torch", "scipy")
    if importlib.util.find_spec("app.modernnca_family") is None:
        pytest.skip("app.modernnca_family not yet merged to main (PR #720 / #815); parity test runs automatically once merged")

    import torch
    from app import modernnca_family as mf

    torch.manual_seed(31)
    rng = np.random.default_rng(108)
    feat_names = [f"f{i}" for i in range(6)]
    n_rows, n_bank = 6, 32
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
        "transform_config": mf.build_transform_config(use_rg=False),
        "architecture": arch,
        "scaler": mf.fit_scaler(x_bank.numpy()),
        "target_stats": {"mean": 0.0, "std": 1.0},
        "bank_sha256": bank_sha,
        "seeds": seeds,
    }
    art_bytes, checksum = mf.serialize_artifact(bundle, metadata={"rg_universe_complete": True})

    loaded = mf.load_artifact_bytes(art_bytes, expected_checksum=checksum)
    expected = np.asarray(mf.predict_bundle(loaded, x_query, feature_names=feat_names, device="cpu"), dtype=np.float64)

    symbols = [f"{2300 + i:04d}" for i in range(n_rows)]
    meta = {
        "model_name": "ModernNCA",
        "version": "v-parity",
        "checksum": checksum,
        "feature_names": feat_names,
        "rg_universe_complete": True,
        "bank_sha256": bank_sha,
    }
    res = _load_serving_in_modal_container({
        "alias": "ModernNCA",
        "base_family": "ModernNCA",
        "artifact_filename": "ModernNCA.pt",
        "artifact_bytes": art_bytes,
        "metadata_bytes": json.dumps(meta).encode("utf-8"),
        "fixture_payload": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "feature_names": feat_names,
            "features": x_query.tolist(),
        },
    })
    assert res["loaded_ok"] is True
    assert res["weights_only_loaded"] is True
    assert res["loaded_via"] == "app.modernnca_family.load_artifact_bytes+predict_bundle"
    assert res["invariants"]["bank_rows"] == n_bank
    assert res["invariants"]["bank_sha256"] == bank_sha
    actual = np.asarray(res["forward_output"]["raw_scores"], dtype=np.float64)
    np.testing.assert_allclose(actual, expected, rtol=0.0, atol=0.0)


@pytest.mark.parametrize("alias,target_mode", [("MASTER", "5d"), ("MASTER_RESID3", "resid3")])
def test_parity_master_pt_when_merged_zero_diff(alias: str, target_mode: str) -> None:
    """CR r2 F1: MASTER/MASTER_RESID3 use `load_artifact_bytes` + `predict_serving_universe`; skip cleanly until merged."""
    _require_deps("torch", "scipy")
    if importlib.util.find_spec("app.master_family") is None:
        pytest.skip("app.master_family not yet merged to main (PR #721 / #815); parity test runs automatically once merged")

    import torch
    from app import master_family as mmf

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
    art_bytes, checksum = mmf.serialize_artifact(bundle, metadata={"data_variant": target_mode})

    symbols = [f"{2300 + i:04d}" for i in range(n_syms)]
    x_seq = rng.normal(0.0, 1.0, size=(n_syms, seq_len, n_ch)).astype(np.float32)
    mkt16_vec = rng.normal(0.0, 1.0, size=(16,)).astype(np.float32)
    serving_window = {"signal_date": "2026-12-04", "symbols": symbols, "x_seq": x_seq}

    loaded = mmf.load_artifact_bytes(art_bytes, expected_checksum=checksum)
    exp_rows, _ = mmf.predict_serving_universe(loaded, serving_window, mkt16_vec=mkt16_vec, device="cpu")
    expected = np.asarray([float(r["raw_score"]) for r in exp_rows], dtype=np.float64)

    meta = {
        "model_name": alias,
        "version": "v-parity",
        "checksum": checksum,
        "data_variant": target_mode,
    }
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
