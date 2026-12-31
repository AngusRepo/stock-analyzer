"""Card #1050: GNN 3-seed ensemble end-to-end tests (training, serving, batch_prediction,
rehearsal worker, contract attestation, legacy compatibility, and OOF resume).
"""

from __future__ import annotations

import copy
import hashlib
import io
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "ml-controller") not in sys.path:
    sys.path.insert(0, str(ROOT / "ml-controller"))
if str(ROOT / "ml-service") not in sys.path:
    sys.path.insert(0, str(ROOT / "ml-service"))

from app import batch_prediction, gnn_batch_runtime, gnn_training  # noqa: E402
from app.gnn_graph_contract import GNN_GRAPH_SEMANTIC_VERSION  # noqa: E402
from app.gnn_seed_ensemble import (  # noqa: E402
    DEFAULT_GNN_N_SEEDS,
    GNN_ARTIFACT_SCHEMA_V1,
    GNN_ARTIFACT_SCHEMA_V2,
    GNNSeedEnsembleError,
    average_gnn_seed_scores,
    build_gnn_seed_checkpoint_payload,
    gnn_seed_for,
    gnn_seed_schedule,
    load_gnn_models_from_checkpoint_payload,
    predict_gnn_models_scores,
    validate_gnn_n_seeds,
)


class _MemBlob:
    def __init__(self, store: dict[str, bytes], path: str) -> None:
        self._store = store
        self.path = path
        self.name = path
        self.generation = "1"
        self.etag = "etag-1"
        self.size = len(store[path]) if path in store else 0

    def exists(self) -> bool:
        return self.path in self._store

    def reload(self) -> None:
        self.size = len(self._store[self.path]) if self.path in self._store else 0
        self.generation = "1"
        self.etag = "etag-1"

    def download_as_bytes(self, if_generation_match: int | None = None) -> bytes:
        del if_generation_match
        return self._store[self.path]

    def download_as_text(self) -> str:
        return self._store[self.path].decode("utf-8")

    def download_to_file(self, buf: io.BytesIO) -> None:
        buf.write(self._store[self.path])

    def upload_from_string(self, raw: bytes | str, content_type: str | None = None, if_generation_match: int | None = None) -> None:
        del content_type
        if if_generation_match == 0 and self.path in self._store:
            raise RuntimeError("precondition_failed")
        self._store[self.path] = raw.encode("utf-8") if isinstance(raw, str) else bytes(raw)


class _MemBucket:
    _counter = 0

    def __init__(self) -> None:
        _MemBucket._counter += 1
        self.name = f"mem-bucket-{_MemBucket._counter}"
        self.objects: dict[str, bytes] = {}

    def blob(self, path: str) -> _MemBlob:
        return _MemBlob(self.objects, path)


def _synthetic_npz_bucket(
    *,
    gcs_prefix: str = "universal",
    n_dates: int = 14,
    n_stocks: int = 8,
    n_features: int = 6,
    feature_names_override: list[str] | None = None,
    seed: int = 7,
) -> tuple[_MemBucket, list[str], list[str]]:
    from datetime import date, timedelta

    rng = np.random.default_rng(seed)
    feature_names = list(feature_names_override) if feature_names_override is not None else [f"f_{i}" for i in range(n_features)]
    n_features = len(feature_names)
    base_dt = date(2026, 5, 1)
    dates_list = [(base_dt + timedelta(days=d)).isoformat() for d in range(n_dates)]
    known_list = [(base_dt + timedelta(days=d + 7)).isoformat() for d in range(n_dates)]
    symbols_base = [f"SYN{i:03d}" for i in range(n_stocks)]
    sectors_base = ["sec_a" if i % 2 == 0 else "sec_b" for i in range(n_stocks)]

    rows_x: list[np.ndarray] = []
    rows_y: list[float] = []
    rows_ret: list[float] = []
    rows_date: list[str] = []
    rows_known: list[str] = []
    rows_sym: list[str] = []
    rows_sec: list[str] = []
    rows_mkt: list[str] = []
    for d_idx, dt in enumerate(dates_list):
        x_d = rng.normal(size=(n_stocks, n_features)).astype(np.float32)
        ret_d = (0.15 * x_d[:, 0] - 0.1 * x_d[:, 1] + rng.normal(scale=0.05, size=n_stocks)).astype(np.float32)
        ranks_d = np.linspace(0.05, 0.95, n_stocks, dtype=np.float32)
        order = np.argsort(ret_d)
        y_d = np.empty_like(ranks_d)
        y_d[order] = ranks_d
        for s_idx in range(n_stocks):
            rows_x.append(x_d[s_idx])
            rows_y.append(float(y_d[s_idx]))
            rows_ret.append(float(ret_d[s_idx]))
            rows_date.append(dt)
            rows_known.append(known_list[d_idx])
            rows_sym.append(symbols_base[s_idx])
            rows_sec.append(sectors_base[s_idx])
            rows_mkt.append("LISTED" if s_idx % 2 == 0 else "OTC")

    buf = io.BytesIO()
    np.savez_compressed(
        buf,
        X=np.asarray(rows_x, dtype=np.float32),
        y=np.asarray(rows_y, dtype=np.float32),
        target_returns=np.asarray(rows_ret, dtype=np.float32),
        dates=np.asarray(rows_date, dtype=str),
        label_known_dates=np.asarray(rows_known, dtype=str),
        symbols=np.asarray(rows_sym, dtype=str),
        sectors=np.asarray(rows_sec, dtype=str),
        markets=np.asarray(rows_mkt, dtype=str),
        feature_names=np.asarray(feature_names, dtype=str),
    )
    bucket = _MemBucket()
    bucket.objects[f"{gcs_prefix}/prep/batch_0.npz"] = buf.getvalue()
    bucket.objects[f"{gcs_prefix}/prep/feature_names.json"] = json.dumps(feature_names).encode("utf-8")
    prep_manifest = {
        "schema_version": "active8-canonical-adjusted-prep-v3",
        "status": "ready",
        "output_gcs_prefix": gcs_prefix,
        "feature_names": feature_names,
        "feature_count": len(feature_names),
        "feature_semantic_version": "formal-feature-semantic-v2-full131-exo131",
        "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
        "target_semantic_version": "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4",
        "roundtrip_cost_bps": 18.0,
        "producer_source_sha": "a" * 40,
        "source_business_date": dates_list[-1],
        "as_of_date": dates_list[-1],
        "batch_count": 1,
    }
    prep_manifest["manifest_checksum"] = hashlib.sha256(
        json.dumps(prep_manifest, sort_keys=True).encode("utf-8")
    ).hexdigest()
    bucket.objects[f"{gcs_prefix}/prep/manifest.json"] = json.dumps(prep_manifest).encode("utf-8")
    return bucket, feature_names, dates_list


def _make_three_seed_payload(
    *,
    n_features: int = 4,
    hidden_dim: int = 8,
    seeds: list[int] | None = None,
) -> tuple[dict[str, Any], dict[str, Any], list[Any]]:
    torch = pytest.importorskip("torch")
    pytest.importorskip("torch_geometric")
    seeds = list(seeds or [42, 1042, 2042])
    arch = {"type": "graphsage", "n_features": n_features, "hidden_dim": hidden_dim, "dropout": 0.0}
    models: list[Any] = []
    entries: list[tuple[int, int, dict[str, Any]]] = []
    for k, sd in enumerate(seeds):
        torch.manual_seed(sd)
        model = gnn_batch_runtime._build_graphsage_ranker(arch)
        model.eval()
        models.append(model)
        entries.append((k, sd, model.state_dict()))
    meta = {
        "artifact_schema": GNN_ARTIFACT_SCHEMA_V2,
        "model_name": "GNN",
        "model_type": "graphsage",
        "version": "v_test_3seed",
        "n_seeds": len(seeds),
        "seeds": list(seeds),
        "architecture": arch,
        "feature_names": [f"f_{i}" for i in range(n_features)],
        "feature_standardization": {
            "method": "robust_median_iqr",
            "medians": [0.0] * n_features,
            "scales": [1.0] * n_features,
            "clip_value": 8.0,
        },
        "graph_context": {
            "semantic_version": GNN_GRAPH_SEMANTIC_VERSION,
            "top_k": 2,
            "threshold": 0.1,
        },
        "training_params": {"seed": seeds[0], "n_seeds": len(seeds), "seeds": list(seeds)},
        "seed_ensemble": {
            "n_seeds": len(seeds),
            "seeds": list(seeds),
            "aggregation": "mean_raw",
            "per_seed_cross_sectional_std": [0.1, 0.11, 0.12],
        },
    }
    payload = build_gnn_seed_checkpoint_payload(
        seed_entries=entries,
        architecture=arch,
        metadata=meta,
    )
    return payload, meta, models


def test_seed_schedule_and_n_seeds_validation():
    assert gnn_seed_schedule(0) == [42, 1042, 2042]
    assert gnn_seed_schedule(3) == [45, 1045, 2045]
    assert gnn_seed_for(5, 2) == 2047
    assert validate_gnn_n_seeds(3) == 3
    for bad in (0, 1, 2, 4, True, False, "2", None):
        with pytest.raises(ValueError, match="gnn_n_seeds_invalid"):
            validate_gnn_n_seeds(bad)


def test_single_seed_new_path_bit_identical_to_old_path():
    torch = pytest.importorskip("torch")
    pytest.importorskip("torch_geometric")
    arch = {"type": "graphsage", "n_features": 4, "hidden_dim": 8, "dropout": 0.0}
    torch.manual_seed(42)
    model = gnn_batch_runtime._build_graphsage_ranker(arch)
    model.eval()

    rng = np.random.default_rng(123)
    node_features = rng.normal(size=(10, 4)).astype(np.float32)
    edge_index_np = np.asarray([[0, 1, 2, 3], [1, 0, 3, 2]], dtype=np.int64)
    x_t = torch.tensor(node_features, dtype=torch.float32)
    e_t = torch.tensor(edge_index_np, dtype=torch.long)

    with torch.no_grad():
        old_scores = model(x_t, e_t).detach().cpu().numpy().reshape(-1).astype(np.float32)
    new_scores, per_seed = predict_gnn_models_scores([model], x_t, e_t, apply_sigmoid=False)
    assert len(per_seed) == 1
    assert np.array_equal(new_scores, old_scores)
    assert np.array_equal(average_gnn_seed_scores([old_scores]), old_scores)


def test_perturbing_any_of_three_seeds_changes_averaged_score():
    torch = pytest.importorskip("torch")
    pytest.importorskip("torch_geometric")
    payload, meta, models = _make_three_seed_payload()
    assert "state_dict" not in payload
    assert len(payload["seeds"]) == DEFAULT_GNN_N_SEEDS

    artifact = gnn_batch_runtime.load_graphsage_artifact_from_payload(payload, metadata=meta)
    assert len(artifact.resolved_models()) == 3

    rng = np.random.default_rng(99)
    node_features = rng.normal(size=(12, 4)).astype(np.float32)
    contexts = [{"sector_factor": {"sector_key": "sec_a" if i % 2 == 0 else "sec_b"}} for i in range(12)]
    base_scores, report = gnn_batch_runtime.predict_graphsage_scores(
        artifact, node_features=node_features, price_series=[[] for _ in range(12)], context_records=contexts
    )
    assert report["n_seeds"] == 3
    assert report["seed_ensemble_mode"] == "multi_seed"

    # Verify exact match with manual mean of the 3 individual raw sigmoid scores.
    indiv_scores = []
    for m in models:
        single_art = gnn_batch_runtime.GraphSAGEArtifact(model=m, metadata=meta, source_path="s", version="v")
        s, _ = gnn_batch_runtime.predict_graphsage_scores(
            single_art, node_features=node_features, price_series=[[] for _ in range(12)], context_records=contexts
        )
        indiv_scores.append(s)
    np.testing.assert_allclose(base_scores, np.mean(np.stack(indiv_scores, axis=0), axis=0), rtol=0.0, atol=1e-7)

    # Perturbing each seed k in (0, 1, 2) MUST change the averaged score.
    for k in range(3):
        mutated = copy.deepcopy(payload)
        mutated["seeds"][k]["state_dict"]["head.bias"] = mutated["seeds"][k]["state_dict"]["head.bias"] + 1.5
        mut_art = gnn_batch_runtime.load_graphsage_artifact_from_payload(mutated, metadata=meta)
        mut_scores, _ = gnn_batch_runtime.predict_graphsage_scores(
            mut_art, node_features=node_features, price_series=[[] for _ in range(12)], context_records=contexts
        )
        assert not np.allclose(mut_scores, base_scores, atol=1e-6), f"seed_k={k} did not affect averaged score"


def test_invalid_seed_artifacts_raise_dedicated_exception():
    payload, meta, _ = _make_three_seed_payload()

    # 1. Missing seeds (only 2 seeds)
    two_seeds = copy.deepcopy(payload)
    two_seeds["seeds"] = two_seeds["seeds"][:2]
    with pytest.raises(GNNSeedEnsembleError, match="count_mismatch"):
        gnn_batch_runtime.load_graphsage_artifact_from_payload(two_seeds, metadata=meta)

    # 2. Only 1 seed
    one_seed = copy.deepcopy(payload)
    one_seed["seeds"] = one_seed["seeds"][:1]
    with pytest.raises(GNNSeedEnsembleError, match="count_mismatch"):
        gnn_batch_runtime.load_graphsage_artifact_from_payload(one_seed, metadata=meta)

    # 3. Duplicate seed number
    dup_seed = copy.deepcopy(payload)
    dup_seed["seeds"][1]["seed"] = dup_seed["seeds"][0]["seed"]
    with pytest.raises(GNNSeedEnsembleError, match="duplicate_seed"):
        gnn_batch_runtime.load_graphsage_artifact_from_payload(dup_seed, metadata=meta)

    # 4. Duplicate weights across two distinct seeds
    dup_weights = copy.deepcopy(payload)
    dup_weights["seeds"][2]["state_dict"] = copy.deepcopy(dup_weights["seeds"][0]["state_dict"])
    with pytest.raises(GNNSeedEnsembleError, match="duplicate_weights"):
        gnn_batch_runtime.load_graphsage_artifact_from_payload(dup_weights, metadata=meta)

    # 5a. Seed mismatch where caller metadata conflicts with embedded metadata
    bad_meta = copy.deepcopy(meta)
    bad_meta["seeds"] = [42, 1042, 9999]
    bad_meta["seed_ensemble"]["seeds"] = [42, 1042, 9999]
    bad_meta["training_params"]["seeds"] = [42, 1042, 9999]
    with pytest.raises(GNNSeedEnsembleError, match="seeds_conflict"):
        gnn_batch_runtime.load_graphsage_artifact_from_payload(payload, metadata=bad_meta)

    # 5b. Both embedded metadata AND caller metadata agree on [42, 1042, 9999],
    # while payload["seeds"] entries actually contain [42, 1042, 2042] -> must hit line :321!
    both_bad_payload = copy.deepcopy(payload)
    both_bad_payload["metadata"] = copy.deepcopy(bad_meta)
    with pytest.raises(GNNSeedEnsembleError, match="gnn_seed_ensemble_metadata_seed_mismatch"):
        gnn_batch_runtime.load_graphsage_artifact_from_payload(both_bad_payload, metadata=bad_meta)

    # 5c. Multi-seed artifact where BOTH embedded and caller metadata omit `seeds` -> must fail closed!
    no_seeds_meta = copy.deepcopy(meta)
    no_seeds_meta.pop("seeds", None)
    no_seeds_meta["seed_ensemble"].pop("seeds", None)
    no_seeds_meta["training_params"].pop("seeds", None)
    no_seeds_payload = copy.deepcopy(payload)
    no_seeds_payload["metadata"] = copy.deepcopy(no_seeds_meta)
    with pytest.raises(GNNSeedEnsembleError, match="metadata_missing_seeds"):
        gnn_batch_runtime.load_graphsage_artifact_from_payload(no_seeds_payload, metadata=no_seeds_meta)

    # 5d. Multi-seed artifact where metadata `seeds` is explicitly None or empty -> must fail closed!
    none_seeds_meta = copy.deepcopy(no_seeds_meta)
    none_seeds_meta["seeds"] = None
    none_seeds_payload = copy.deepcopy(payload)
    none_seeds_payload["metadata"] = copy.deepcopy(none_seeds_meta)
    with pytest.raises(GNNSeedEnsembleError, match="metadata_missing_seeds"):
        gnn_batch_runtime.load_graphsage_artifact_from_payload(none_seeds_payload, metadata=none_seeds_meta)

    empty_seeds_meta = copy.deepcopy(no_seeds_meta)
    empty_seeds_meta["seeds"] = []
    empty_seeds_payload = copy.deepcopy(payload)
    empty_seeds_payload["metadata"] = copy.deepcopy(empty_seeds_meta)
    with pytest.raises(GNNSeedEnsembleError, match="metadata_seeds_count_mismatch"):
        gnn_batch_runtime.load_graphsage_artifact_from_payload(empty_seeds_payload, metadata=empty_seeds_meta)

    # 6. Top-level state_dict present alongside seeds
    ambiguous = copy.deepcopy(payload)
    ambiguous["state_dict"] = copy.deepcopy(payload["seeds"][0]["state_dict"])
    with pytest.raises(GNNSeedEnsembleError, match="top_level_state_dict_forbidden"):
        gnn_batch_runtime.load_graphsage_artifact_from_payload(ambiguous, metadata=meta)

    # 7. Legacy state_dict-only payload paired with v2/n_seeds=3 metadata
    mismatched_legacy = {
        "state_dict": copy.deepcopy(payload["seeds"][0]["state_dict"]),
        "architecture": payload["architecture"],
        "metadata": meta,
    }
    with pytest.raises(GNNSeedEnsembleError, match="top_level_state_dict_forbidden|missing_seeds_list"):
        gnn_batch_runtime.load_graphsage_artifact_from_payload(mismatched_legacy, metadata=meta)


def test_batch_prediction_propagates_gnn_seed_error_and_shadow_does_not_block_champions(monkeypatch):
    def _broken_loader(pool=None):
        del pool
        raise GNNSeedEnsembleError("gnn_seed_ensemble_count_mismatch:expected=3:actual=2")

    monkeypatch.setattr(gnn_batch_runtime, "load_graphsage_artifact", _broken_loader)

    ctx = batch_prediction._FeatureBatchContext(
        req=SimpleNamespace(symbol="SYN001", prices=[], runtime_options={}),
        x_latest=np.zeros((1, 4), dtype=np.float32),
        feature_names=["f_0", "f_1", "f_2", "f_3"],
    )

    # Primary serving path MUST propagate GNNSeedEnsembleError (not convert to per-symbol error).
    with pytest.raises(GNNSeedEnsembleError, match="count_mismatch"):
        batch_prediction._apply_gnn_batch_context_predictions(
            [ctx],
            pool={"models": {"GNN": {"status": "active", "version": "v1", "gcs_path": "universal/gnn/v1.pt"}}},
            model_status={"GNN": "active"},
        )
    assert ctx.model_errors == []

    # Shadow path MUST swallow GNNSeedEnsembleError so a broken shadow GNN never blocks champions.
    ctx_shadow = batch_prediction._FeatureBatchContext(
        req=SimpleNamespace(symbol="SYN001", prices=[], runtime_options={}),
        x_latest=np.zeros((1, 4), dtype=np.float32),
        feature_names=["f_0", "f_1", "f_2", "f_3"],
        rank_scores={"LightGBM": 0.65},
    )
    monkeypatch.setattr(batch_prediction, "_active8_shadow_candidate_names", lambda pool: ("GNN",))
    monkeypatch.setattr(
        batch_prediction,
        "_active8_shadow_candidate_entry",
        lambda name, pool: {
            "status": "active",
            "version": "v_shadow",
            "gcs_path": "universal/gnn/v_shadow.pt",
        },
    )
    monkeypatch.setattr(
        batch_prediction,
        "_active8_shadow_candidate_pool",
        lambda name, pool: {
            "models": {
                "GNN": {
                    "status": "active",
                    "version": "v_shadow",
                    "gcs_path": "universal/gnn/v_shadow.pt",
                }
            }
        },
    )
    batch_prediction._apply_active8_shadow_feature_predictions([ctx_shadow], pool={})
    assert ctx_shadow.rank_scores["LightGBM"] == 0.65
    assert any("GNNSeedEnsembleError" in err for err in ctx_shadow.challenger_errors)


def test_legacy_single_seed_artifact_still_loads_and_scores():
    torch = pytest.importorskip("torch")
    pytest.importorskip("torch_geometric")
    arch = {"type": "graphsage", "n_features": 4, "hidden_dim": 8, "dropout": 0.0}
    torch.manual_seed(42)
    model = gnn_batch_runtime._build_graphsage_ranker(arch)
    model.eval()
    legacy_meta = {
        "artifact_schema": GNN_ARTIFACT_SCHEMA_V1,
        "model_name": "GNN",
        "model_type": "graphsage",
        "version": "v_legacy",
        "architecture": arch,
        "feature_standardization": {
            "method": "robust_median_iqr",
            "medians": [0.0] * 4,
            "scales": [1.0] * 4,
            "clip_value": 8.0,
        },
        "graph_context": {
            "semantic_version": GNN_GRAPH_SEMANTIC_VERSION,
            "top_k": 2,
            "threshold": 0.1,
        },
    }
    legacy_payload = {
        "state_dict": model.state_dict(),
        "architecture": arch,
        "metadata": legacy_meta,
    }
    artifact = gnn_batch_runtime.load_graphsage_artifact_from_payload(legacy_payload, metadata=legacy_meta)
    assert len(artifact.resolved_models()) == 1
    assert artifact.seed_ensemble_report["mode"] == "legacy_single_seed"
    scores, report = gnn_batch_runtime.predict_graphsage_scores(
        artifact,
        node_features=np.ones((5, 4), dtype=np.float32),
        price_series=[[] for _ in range(5)],
        context_records=[{"sector_factor": {"sector_key": "sec_a"}} for _ in range(5)],
    )
    assert scores.shape == (5,)
    assert report["n_seeds"] == 1


def test_shared_graph_build_matches_per_seed_graph_build_and_oof_metadata(monkeypatch):
    torch = pytest.importorskip("torch")
    pytest.importorskip("torch_geometric")
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "a" * 40)

    from app.formal_feature_contract import FEATURES131

    bucket, feature_names, _dates = _synthetic_npz_bucket(
        n_dates=14, n_stocks=8, feature_names_override=list(FEATURES131)
    )
    monkeypatch.setattr(gnn_training, "_get_bucket", lambda: bucket)

    # Track graph snapshot build count to confirm standardization + graph build run ONCE per fold, NOT 3x.
    build_calls = []
    orig_build = gnn_training._build_graph_snapshots

    def _tracked_build(*args, **kwargs):
        build_calls.append(1)
        return orig_build(*args, **kwargs)

    monkeypatch.setattr(gnn_training, "_build_graph_snapshots", _tracked_build)

    payload = {
        "gcs_prefix": "universal",
        "batch_count": 1,
        "output_model_version": "v_wf_w3",
        "generation_mode": "purged_oof",
        "cohort_id": "cohort_1050_test",
        "fold_id": "w3",
        "window_id": 3,
        "train_start": "2026-05-01",
        "train_end": "2026-05-10",
        "test_start": "2026-05-11",
        "test_end": "2026-05-14",
        "epochs": 2,
        "hidden_dim": 8,
        "dropout": 0.0,
        "max_train_dates_per_epoch": 10,
        "edge_top_k": 3,
        "edge_threshold": 0.1,
        "seed": 42,
        "n_seeds": 3,
    }
    res = gnn_training.train_graphsage_universal(payload)
    # Exactly 2 calls: 1x train_graphs, 1x test_graphs (shared across all 3 seeds).
    assert len(build_calls) == 2

    meta = res["metadata"]
    assert meta["artifact_schema"] == GNN_ARTIFACT_SCHEMA_V2
    assert meta["n_seeds"] == 3
    assert meta["seeds"] == [45, 1045, 2045]
    assert meta["training_params"]["seed"] == 45
    assert meta["training_params"]["reproducibility"]["seed"] == 45
    assert meta["training_params"]["seeds"] == [45, 1045, 2045]
    assert meta["training_params"]["base_seed"] == 42
    assert meta["training_params"]["window_id"] == 3
    assert len(meta["seed_ensemble"]["per_seed_cross_sectional_std"]) == 3

    # Verify .pt checkpoint has NO top-level state_dict and loads cleanly via formal loader.
    ckpt_bytes = bucket.objects[res["artifact_path"]]
    ckpt = torch.load(io.BytesIO(ckpt_bytes), map_location="cpu", weights_only=True)
    assert "state_dict" not in ckpt
    assert [entry["seed"] for entry in ckpt["seeds"]] == [45, 1045, 2045]
    loaded_art = gnn_batch_runtime.load_graphsage_artifact_from_payload(ckpt, metadata=meta)
    assert len(loaded_art.resolved_models()) == 3

    # Verify OOF artifact carries split_metadata.n_seeds == 3.
    oof_raw = bucket.objects[res["oof_artifact"]["path"]]
    oof_npz = np.load(io.BytesIO(oof_raw), allow_pickle=False)
    oof_meta = json.loads(str(oof_npz["metadata"].item()))
    assert oof_meta["split_metadata"]["n_seeds"] == 3
    assert oof_meta["split_metadata"]["seeds"] == [45, 1045, 2045]

    # Prove shared graph build == separate graph build per seed (bit-for-bit identical weights & scores).
    # Load raw arrays and independently rebuild graphs per seed for comparison.
    x_raw, _bl_y, target_returns, dates, sectors, _syms, mkts, known, _io = gnn_training._load_npz_batches(
        bucket, gcs_prefix="universal", batch_count=1
    )
    from app.purged_cv import purged_explicit_walk_forward_indices

    train_idx, test_idx, _ = purged_explicit_walk_forward_indices(
        dates, train_start="2026-05-01", train_end="2026-05-10",
        test_start="2026-05-11", test_end="2026-05-14", label_horizon_days=5, label_known_dates=known,
    )
    y_rank = gnn_training.recompute_global_cross_sectional_rank(target_returns, dates, mkts)
    x_std, _, _ = gnn_training._robust_standardize(x_raw[train_idx], x_raw, clip_value=8.0)
    train_groups = gnn_training._group_by_date(train_idx, dates)
    test_groups = gnn_training._group_by_date(test_idx, dates)

    sep_models = []
    for k, sd in enumerate([45, 1045, 2045]):
        # Separate graph rebuild for each seed
        sep_train_graphs, _ = orig_build(train_groups, x=x_std, sectors=sectors, top_k=3, threshold=0.1)
        gnn_training.configure_training_reproducibility(sd)
        m = gnn_training._build_model(n_features=x_std.shape[1], hidden_dim=8, dropout=0.0)
        opt = torch.optim.AdamW(m.parameters(), lr=gnn_training.DEFAULT_LR, weight_decay=gnn_training.DEFAULT_WEIGHT_DECAY)
        rng = np.random.default_rng(sd)
        for _ in range(2):
            m.train()
            order = np.arange(len(sep_train_graphs), dtype=np.int64)
            rng.shuffle(order)
            for gi in order.tolist():
                idx, edge_np = sep_train_graphs[int(gi)]
                opt.zero_grad(set_to_none=True)
                pred = torch.sigmoid(m(torch.tensor(x_std[idx]), torch.tensor(edge_np, dtype=torch.long)))
                loss = torch.nn.functional.smooth_l1_loss(pred, torch.tensor(y_rank[idx]))
                loss.backward()
                torch.nn.utils.clip_grad_norm_(m.parameters(), max_norm=3.0)
                opt.step()
        sep_models.append(m)

    sep_test_graphs, _ = orig_build(test_groups, x=x_std, sectors=sectors, top_k=3, threshold=0.1)
    sep_eval = gnn_training._evaluate(
        sep_models, groups=test_groups, x=x_std, y=y_rank, sectors=sectors,
        device=torch.device("cpu"), top_k=3, threshold=0.1, graph_snapshots=sep_test_graphs,
        include_predictions=True, dates=dates,
    )
    assert np.array_equal(sep_eval["_predictions"], np.asarray(oof_npz["raw_scores"], dtype=np.float32))


def test_full_fit_gnn_passes_r33_contract_attestation_and_registry(monkeypatch):
    pytest.importorskip("torch")
    pytest.importorskip("torch_geometric")
    from services.active8_release_model_profiles import (
        LOCAL_EXECUTION_PROFILE,
        R33_PROFILE,
        gnn_metadata_blocker,
    )
    from services.active8_release_training_contract import (
        build_release_training_contract,
        validate_model_training_config_attestation,
    )

    source_sha = "b" * 40
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", source_sha)

    from app.formal_feature_contract import FEATURES131

    fullfit_prefix = "universal/canonical/fullfit1050"
    bucket, feature_names, dates_list = _synthetic_npz_bucket(
        gcs_prefix=fullfit_prefix,
        n_dates=62,
        n_stocks=16,
        feature_names_override=list(FEATURES131),
    )
    monkeypatch.setattr(gnn_training, "_get_bucket", lambda: bucket)

    # Known dates end at base_dt + 61 + 7 = 2026-07-08; cutoff 2026-07-10 is strictly after all known dates.
    cutoff_date = "2026-07-10"
    snapshot = {"snapshot_id": f"backtest_dataset:{cutoff_date}:test", "business_date": cutoff_date}
    contract = build_release_training_contract(
        run_date=cutoff_date,
        dataset_snapshot=snapshot,
        producer_source_sha=source_sha,
        execution_profile=LOCAL_EXECUTION_PROFILE,
        model_profile_schema_version=R33_PROFILE,
        models=["LightGBM", "ExtraTrees", "TabM", "GNN"],
    )
    gnn_profile = contract["model_profiles"]["GNN"]
    assert gnn_profile["payload_config"]["n_seeds"] == 3
    assert gnn_profile["required_effective_config"]["n_seeds"] == 3

    payload = {
        **gnn_profile["payload_config"],
        "gcs_prefix": fullfit_prefix,
        "batch_count": 1,
        "output_model_version": "v_fullfit_1050",
        "candidate_type": "oof_full_fit_release",
        "run_date": cutoff_date,
        "as_of_date": cutoff_date,
        "dataset_snapshot": snapshot,
        "release_training_contract": contract,
        "window_id": 7,  # Must be ignored for full-fit (window_id=0 forced -> seeds=[42, 1042, 2042])
    }
    res = gnn_training.train_graphsage_universal(payload)
    meta = res["metadata"]
    assert meta["n_seeds"] == 3
    assert meta["seeds"] == [42, 1042, 2042]
    assert meta["training_params"]["seed"] == 42
    assert meta["training_params"]["window_id"] == 0
    assert meta["training_params"]["reproducibility"]["seed"] == 42
    assert meta["deployment_fit"]["performed"] is True
    assert meta["deployment_fit"]["n_seeds"] == 3

    verified = validate_model_training_config_attestation(
        meta["model_training_config_attestation"],
        expected_model_name="GNN",
    )
    assert verified["effective_config"]["n_seeds"] == 3
    assert verified["effective_config"]["seed"] == 42
    assert gnn_metadata_blocker(meta) is None

    # Non-3 n_seeds must fail closed before training.
    with pytest.raises(ValueError, match="gnn_n_seeds_invalid"):
        gnn_training.train_graphsage_universal({**payload, "n_seeds": 2})


def test_rehearsal_modal_container_worker_uses_formal_gnn_loader():
    torch = pytest.importorskip("torch")
    pytest.importorskip("torch_geometric")
    rehearsal_dir = str(ROOT / "scripts" / "r33_colab" / "rehearsal")
    if rehearsal_dir not in sys.path:
        sys.path.insert(0, rehearsal_dir)
    import modal_container_worker as worker  # noqa: E402

    payload, meta, _ = _make_three_seed_payload(n_features=4, hidden_dim=8)
    buf = io.BytesIO()
    torch.save(payload, buf)
    raw = buf.getvalue()
    sha = hashlib.sha256(raw).hexdigest()

    x_arr = np.random.default_rng(55).normal(size=(6, 4)).astype(np.float32)
    contexts = [{"sector_factor": {"sector_key": "sec_a" if i % 2 == 0 else "sec_b"}} for i in range(6)]
    symbols = [f"SYN{i:03d}" for i in range(6)]
    scoped = {
        "features": x_arr.tolist(),
        "feature_names": meta["feature_names"],
        "price_series": [[] for _ in range(6)],
        "context_records": contexts,
    }
    scores, feat_cnt, path_used, _p, _sl, _ok = worker._run_torch_serving_forward(
        alias="GNN",
        base_family="GNN",
        artifact_bytes=raw,
        actual_sha256=sha,
        metadata=meta,
        scoped=scoped,
        fixture_payload={},
        dates=["2026-06-01"],
        symbols=symbols,
        device="cpu",
    )
    assert feat_cnt == 4
    assert path_used == "app.gnn_batch_runtime.predict_graphsage_scores"

    art = gnn_batch_runtime.load_graphsage_artifact_from_payload(payload, metadata=meta)
    expected_scores, _ = gnn_batch_runtime.predict_graphsage_scores(
        art, node_features=x_arr, price_series=[[] for _ in range(6)], context_records=contexts
    )
    np.testing.assert_allclose(scores, expected_scores, rtol=0.0, atol=1e-7)

    # Tampered 2-seed payload must raise GNNSeedEnsembleError inside rehearsal worker too.
    bad = copy.deepcopy(payload)
    bad["seeds"] = bad["seeds"][:2]
    bad_buf = io.BytesIO()
    torch.save(bad, bad_buf)
    bad_raw = bad_buf.getvalue()
    with pytest.raises(GNNSeedEnsembleError, match="count_mismatch"):
        worker._run_torch_serving_forward(
            alias="GNN",
            base_family="GNN",
            artifact_bytes=bad_raw,
            actual_sha256=hashlib.sha256(bad_raw).hexdigest(),
            metadata=meta,
            scoped=scoped,
            fixture_payload={},
            dates=["2026-06-01"],
            symbols=symbols,
            device="cpu",
        )


def test_oof_resume_checks_gnn_n_seeds_and_rejects_mismatch(monkeypatch):
    import modal_app  # noqa: E402
    from app.formal_feature_contract import FEATURE131_SEMANTIC, R33_PROFILE  # noqa: E402
    from app.oof_lineage import save_oof_prediction_artifact  # noqa: E402

    source_sha = "c" * 40
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", source_sha)

    def _run_resume(split_extra: dict[str, Any], metric_extra: dict[str, Any] | None = None):
        bucket = _MemBucket()
        cohort_id = "cohort-resume-1050"
        prep_prefix = "universal/canonical/resume1050"
        prep_manifest = {
            "schema_version": "active8-canonical-adjusted-prep-v3",
            "status": "ready",
            "output_gcs_prefix": prep_prefix,
            "feature_semantic_version": FEATURE131_SEMANTIC,
            "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
            "target_semantic_version": "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4",
            "roundtrip_cost_bps": 18.0,
            "producer_source_sha": source_sha,
        }
        prep_checksum = hashlib.sha256(json.dumps(prep_manifest, sort_keys=True).encode("utf-8")).hexdigest()
        prep_manifest["manifest_checksum"] = prep_checksum
        bucket.objects[f"{prep_prefix}/prep/manifest.json"] = json.dumps(prep_manifest).encode("utf-8")

        oof = save_oof_prediction_artifact(
            bucket=bucket,
            gcs_prefix=prep_prefix,
            cohort_id=cohort_id,
            fold_id="w0",
            model_name="GNN",
            artifact_version=f"{cohort_id}-w0",
            raw_scores=np.asarray([0.2, 0.7, 0.5]),
            targets=np.asarray([-0.01, 0.03, 0.01]),
            dates=np.asarray(["2026-07-08", "2026-07-08", "2026-07-09"]),
            symbols=np.asarray(["SYN001", "SYN002", "SYN003"]),
            markets=np.asarray(["LISTED", "LISTED", "OTC"]),
            label_known_dates=np.asarray(["2026-07-15", "2026-07-15", "2026-07-16"]),
            split_metadata={
                "train_range": ["2026-04-01", "2026-07-07"],
                "test_range": ["2026-07-08", "2026-07-22"],
                "method": "walk_forward_explicit_label_purged",
                "train_label_known_max": "2026-07-07",
                **split_extra,
            },
            feature_semantic_version=FEATURE131_SEMANTIC,
        )
        parent = {
            "schema_version": "active8-oof-cohort-manifest-v5",
            "status": "ready",
            "generation_mode": "purged_oof",
            "cohort_id": cohort_id,
            "model_set": ["GNN"],
            "model_profile_schema_version": R33_PROFILE,
            "producer_source_sha": source_sha,
            "target_semantic_version": "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4",
            "score_semantic_version": "same-market-same-date-average-tie-percentile-rank-v2",
            "prep_gcs_prefix": prep_prefix,
            "prep_manifest": {
                "manifest_checksum": prep_checksum,
                "feature_semantic_version": FEATURE131_SEMANTIC,
                "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
            },
            "sequence_gcs_prefix": "universal/seq",
            "sequence_manifest": {"artifact_checksum": "2" * 64},
            "windows": [
                {
                    "window_id": 0,
                    "train_range": ["2026-04-01", "2026-07-07"],
                    "test_range": ["2026-07-08", "2026-07-22"],
                    "model_metrics": {
                        "GNN": {
                            "status": "ready",
                            "oof_artifact": oof["path"],
                            "artifact_checksum": oof["payload_checksum"],
                            "coverage": 1.0,
                            "coverage_gate_semantics": "predicted_rows_over_eligible_rows",
                            "coverage_mode": "graph_snapshot",
                            **(metric_extra or {}),
                        }
                    },
                }
            ],
        }
        parent["manifest_checksum"] = hashlib.sha256(
            json.dumps(parent, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()
        resume_path = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
        bucket.objects[resume_path] = json.dumps(parent).encode("utf-8")
        return modal_app._load_verified_oof_resume_windows(
            {
                "resume_manifest_path": resume_path,
                "model_profile_schema_version": R33_PROFILE,
            },
            bucket=bucket,
            requested_windows=[
                {
                    "window_id": 0,
                    "train_start": "2026-04-01",
                    "train_end": "2026-07-07",
                    "test_start": "2026-07-08",
                    "test_end": "2026-07-22",
                }
            ],
            models=["GNN"],
        )

    # Old 1-seed fold (missing n_seeds) -> MUST fail!
    with pytest.raises(ValueError, match="active8_oof_resume_n_seeds_mismatch:w0:GNN"):
        _run_resume({})

    # Explicit mismatched n_seeds=1 -> MUST fail!
    with pytest.raises(ValueError, match="active8_oof_resume_n_seeds_mismatch:w0:GNN"):
        _run_resume({"n_seeds": 1})

    # Matching n_seeds=3 in OOF but mismatched n_seeds=1 in model_metrics -> MUST fail!
    with pytest.raises(ValueError, match="active8_oof_resume_n_seeds_mismatch:w0:GNN"):
        _run_resume({"n_seeds": 3}, metric_extra={"n_seeds": 1})

    # Matching n_seeds=3 -> succeeds!
    reused, parent_info = _run_resume({"n_seeds": 3}, metric_extra={"n_seeds": 3})
    assert 0 in reused
    assert parent_info is not None


def test_batch_prediction_import_failure_records_per_symbol_error_without_unbound_local(monkeypatch):
    """If importing gnn_batch_runtime fails, _apply_gnn_batch_context_predictions must record
    a per-symbol error rather than raising UnboundLocalError on GNNSeedEnsembleError."""
    monkeypatch.setitem(sys.modules, "app.gnn_batch_runtime", None)
    ctx = batch_prediction._FeatureBatchContext(
        req=SimpleNamespace(symbol="SYN001", prices=[], runtime_options={}),
        x_latest=np.zeros((1, 4), dtype=np.float32),
        feature_names=["f_0", "f_1", "f_2", "f_3"],
    )
    batch_prediction._apply_gnn_batch_context_predictions(
        [ctx],
        pool={"models": {"GNN": {"status": "active", "version": "v1", "gcs_path": "universal/gnn/v1.pt"}}},
        model_status={"GNN": "active"},
    )
    assert len(ctx.model_errors) == 1
    assert ctx.model_errors[0].startswith("GNN: ")


def test_walk_forward_orchestrator_records_gnn_n_seeds_in_manifest(monkeypatch):
    """Real walk_forward_orchestrator consolidation path must persist GNN n_seeds into model_metrics."""
    import google.cloud.storage as storage  # noqa: E402
    import modal_app  # noqa: E402
    from app.formal_feature_contract import FEATURE131_SEMANTIC  # noqa: E402
    from app.oof_lineage import save_oof_prediction_artifact  # noqa: E402
    from tests.test_market_challenger_orchestrator import Clock, WINDOWS, install, run  # noqa: E402

    clock = Clock()
    published = install(monkeypatch, clock, windows=WINDOWS[:1], slots={})
    bucket = storage.Client().bucket("b")

    oof_bucket = _MemBucket()
    oof_rec = save_oof_prediction_artifact(
        bucket=oof_bucket,
        gcs_prefix="universal",
        cohort_id="c",
        fold_id="w0",
        model_name="GNN",
        artifact_version="c-w0",
        raw_scores=np.asarray([0.2, 0.7, 0.5, 0.4]),
        targets=np.asarray([-0.01, 0.03, 0.01, -0.02]),
        dates=np.asarray([WINDOWS[0]["test_start"]] * 4),
        symbols=np.asarray(["SYN001", "SYN002", "SYN003", "SYN004"]),
        markets=np.asarray(["LISTED", "LISTED", "OTC", "OTC"]),
        label_known_dates=np.asarray([WINDOWS[0]["test_end"]] * 4),
        split_metadata={
            "train_range": [WINDOWS[0]["train_start"], WINDOWS[0]["train_end"]],
            "test_range": [WINDOWS[0]["test_start"], WINDOWS[0]["test_end"]],
            "method": "walk_forward_explicit_label_purged",
            "train_label_known_max": WINDOWS[0]["train_end"],
            "n_seeds": DEFAULT_GNN_N_SEEDS,
        },
        feature_semantic_version=FEATURE131_SEMANTIC,
    )
    bucket.values[oof_rec["path"]] = oof_bucket.objects[oof_rec["path"]]

    sent_payloads: list[dict[str, Any]] = []

    async def _gnn_ready(payload):
        sent_payloads.append(dict(payload))
        return {
            "oof_artifact": {
                "path": oof_rec["path"],
                "payload_checksum": oof_rec["payload_checksum"],
            },
            "ic_tracking": {
                "GNN": {
                    "oos_ic": 0.04,
                    "oos_samples": 4,
                    "model_cpcv": {
                        "coverage_gate_value": 1.0,
                        "coverage_gate_semantics": "predicted_rows_over_eligible_rows",
                        "policy": {"coverage_mode": "graph_snapshot"},
                    },
                }
            },
            "metadata_path": "walk_forward/oof_cohorts/c/w0/metadata_GNN.json",
            "metadata": {"n_seeds": int(payload["n_seeds"])},
        }

    modal_app.train_gnn_graphsage_universal.remote.aio = _gnn_ready
    run(WINDOWS[:1], models=["GNN"])

    assert len(sent_payloads) == 1
    assert sent_payloads[0]["n_seeds"] == DEFAULT_GNN_N_SEEDS
    gnn_metric = published["manifest"]["windows"][0]["model_metrics"]["GNN"]
    assert gnn_metric["status"] == "ready"
    assert gnn_metric["n_seeds"] == DEFAULT_GNN_N_SEEDS


def test_single_seed_training_bit_for_bit_matches_pre_1050_loop(monkeypatch):
    """Single-seed training via the new train_graphsage_universal path must produce bit-for-bit
    identical weights and evaluation scores compared to the pre-#1050 single-seed training loop."""
    torch = pytest.importorskip("torch")
    import torch.nn.functional as F
    pytest.importorskip("torch_geometric")
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "d" * 40)

    from app.formal_feature_contract import FEATURES131
    configure_training_reproducibility = gnn_training.configure_training_reproducibility

    bucket, _feature_names, dates = _synthetic_npz_bucket(
        n_dates=14, n_stocks=8, feature_names_override=list(FEATURES131)
    )
    monkeypatch.setattr(gnn_training, "_get_bucket", lambda: bucket)

    # Capture models_by_seed and exact standardized inputs from the new 3-seed training path.
    captured_three: dict[str, Any] = {}
    real_save = gnn_training._save_artifact

    def _capture_three(*, bucket, models_by_seed, version, metadata, folder="universal/gnn"):
        captured_three["models_by_seed"] = [
            (k, sd, {n: v.detach().cpu().clone() for n, v in m.state_dict().items()})
            for k, sd, m in models_by_seed
        ]
        return real_save(bucket=bucket, models_by_seed=models_by_seed, version=version, metadata=metadata, folder=folder)

    monkeypatch.setattr(gnn_training, "_save_artifact", _capture_three)

    payload = {
        "gcs_prefix": "universal",
        "batch_count": 1,
        "output_model_version": "gnn-parity-v1",
        "epochs": 2,
        "hidden_dim": 8,
        "dropout": 0.0,
        "lr": 1e-3,
        "weight_decay": 1e-4,
        "max_train_dates_per_epoch": 10,
        "edge_top_k": 2,
        "edge_threshold": 0.1,
        "standardization_clip": 8.0,
        "seed": 42,
        "window_id": 0,
        "train_start": dates[0],
        "train_end": dates[8],
        "test_start": dates[10],
        "test_end": dates[-1],
        "generation_mode": "purged_oof",
        "cohort_id": "c-parity",
        "fold_id": "w0",
    }
    res_three = gnn_training.train_graphsage_universal(payload)
    assert res_three["metadata"]["n_seeds"] == 3
    seed0_k, seed0_val, seed0_state = captured_three["models_by_seed"][0]
    assert (seed0_k, seed0_val) == (0, 42)

    # Independent pre-#1050 single-seed training loop on the exact same bucket/payload.
    x_raw, _bl_y, target_returns, arr_dates, sectors, _symbols, markets, label_known_dates, _io = (
        gnn_training._load_npz_batches(bucket, gcs_prefix="universal", batch_count=1)
    )
    y = gnn_training.recompute_global_cross_sectional_rank(target_returns, arr_dates, markets)
    finite_mask = np.isfinite(y) & np.isfinite(target_returns)
    x_raw = x_raw[finite_mask]
    y = np.clip(y[finite_mask], 0.0, 1.0).astype(np.float32)
    arr_dates = arr_dates[finite_mask]
    sectors = sectors[finite_mask]
    label_known_dates = label_known_dates[finite_mask]

    from app.purged_cv import purged_explicit_walk_forward_indices

    train_idx, test_idx, _ = purged_explicit_walk_forward_indices(
        arr_dates,
        train_start=payload["train_start"],
        train_end=payload["train_end"],
        test_start=payload["test_start"],
        test_end=payload["test_end"],
        label_horizon_days=5,
        label_known_dates=label_known_dates,
    )
    x_std, _med, _scl = gnn_training._robust_standardize(x_raw[train_idx], x_raw, clip_value=8.0)
    train_groups = gnn_training._group_by_date(train_idx, arr_dates)
    test_groups = gnn_training._group_by_date(test_idx, arr_dates)
    train_graphs, _ = gnn_training._build_graph_snapshots(
        train_groups, x=x_std, sectors=sectors, top_k=2, threshold=0.1
    )
    test_graphs, _ = gnn_training._build_graph_snapshots(
        test_groups, x=x_std, sectors=sectors, top_k=2, threshold=0.1
    )

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    configure_training_reproducibility(42)
    ref_model = gnn_training._build_model(n_features=x_std.shape[1], hidden_dim=8, dropout=0.0).to(device)
    optimizer = torch.optim.AdamW(ref_model.parameters(), lr=1e-3, weight_decay=1e-4)
    rng = np.random.default_rng(42)
    for _epoch in range(2):
        ref_model.train()
        order = np.arange(len(train_graphs), dtype=np.int64)
        rng.shuffle(order)
        order = order[: max(1, min(10, len(order)))]
        for g_idx in order.tolist():
            idx, edge_np = train_graphs[int(g_idx)]
            xb = torch.tensor(x_std[idx], dtype=torch.float32, device=device)
            yb = torch.tensor(y[idx], dtype=torch.float32, device=device)
            edge = torch.tensor(edge_np, dtype=torch.long, device=device)
            optimizer.zero_grad(set_to_none=True)
            pred = torch.sigmoid(ref_model(xb, edge))
            loss = F.smooth_l1_loss(pred, yb)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(ref_model.parameters(), max_norm=3.0)
            optimizer.step()

    ref_state = {n: v.detach().cpu().clone() for n, v in ref_model.state_dict().items()}
    assert set(seed0_state.keys()) == set(ref_state.keys())
    for key in ref_state:
        assert torch.equal(seed0_state[key], ref_state[key]), f"weight mismatch for {key}"

    # Also verify single-seed evaluation through the new _evaluate([model]) matches old _evaluate(model).
    eval_new = gnn_training._evaluate(
        [ref_model], groups=test_groups, x=x_std, y=y, sectors=sectors,
        device=device, top_k=2, threshold=0.1, graph_snapshots=test_graphs,
        include_predictions=True, dates=arr_dates,
    )
    eval_old = gnn_training._evaluate(
        ref_model, groups=test_groups, x=x_std, y=y, sectors=sectors,
        device=device, top_k=2, threshold=0.1, graph_snapshots=test_graphs,
        include_predictions=True, dates=arr_dates,
    )
    assert np.array_equal(eval_new["_predictions"], eval_old["_predictions"])
    assert eval_new["oos_ic"] == eval_old["oos_ic"]
    assert eval_new["daily_ic_mean"] == eval_old["daily_ic_mean"]
    assert eval_new["dead_zone_share"] == eval_old["dead_zone_share"]

    # And verify single-seed execution through train_graphsage_universal itself (with n_seeds=1 override in test)
    # produces the exact same trained weights and OOF predictions bit-for-bit!
    captured_one: dict[str, Any] = {}
    monkeypatch.setattr(gnn_training, "validate_gnn_n_seeds", lambda n, **kw: int(n))
    monkeypatch.setattr(gnn_training, "gnn_seed_schedule", lambda wid, n_seeds=1, base_seed=42: [base_seed + wid])

    def _capture_one(*, bucket, models_by_seed, version, metadata, folder="universal/gnn"):
        captured_one["models_by_seed"] = [
            (k, sd, {n: v.detach().cpu().clone() for n, v in m.state_dict().items()})
            for k, sd, m in models_by_seed
        ]
        return {"artifact_path": f"{folder}/{version}.pt", "metadata_path": f"{folder}/metadata_{version}.json",
                "checksum": "sha256:0", "metadata": metadata}

    monkeypatch.setattr(gnn_training, "_save_artifact", _capture_one)
    res_one = gnn_training.train_graphsage_universal(
        {**payload, "n_seeds": 1, "cohort_id": "c-parity-1seed", "output_model_version": "gnn-parity-1seed"}
    )
    assert len(captured_one["models_by_seed"]) == 1
    one_state = captured_one["models_by_seed"][0][2]
    for key in ref_state:
        assert torch.equal(one_state[key], ref_state[key]), f"single-seed train_graphsage_universal mismatch for {key}"
    oof_one = np.load(io.BytesIO(bucket.objects[res_one["oof_artifact"]["path"]]), allow_pickle=False)
    assert np.array_equal(oof_one["raw_scores"], eval_old["_predictions"])
    assert res_one["ic_tracking"]["GNN"]["oos_ic"] == eval_old["oos_ic"]
