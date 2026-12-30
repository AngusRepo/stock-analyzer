from __future__ import annotations

import numpy as np
import pytest

from app import gnn_batch_runtime, model_serving_contract as model_pool


def test_correlation_edge_index_builds_batch_context_graph():
    returns_matrix = np.asarray(
        [
            [0.01, 0.02, 0.03, 0.04],
            [0.011, 0.021, 0.031, 0.041],
            [-0.04, -0.03, -0.02, -0.01],
        ],
        dtype=np.float32,
    )

    edge_index, report = gnn_batch_runtime.build_correlation_edge_index(
        returns_matrix,
        threshold=0.9,
        top_k=0,
    )

    edges = {tuple(edge) for edge in edge_index.T.tolist()}
    assert (0, 1) in edges
    assert (1, 0) in edges
    assert report["n_nodes"] == 3
    assert report["n_edges"] == edge_index.shape[1]
    assert report["edge_source"] == "price_correlation_v1"


def test_correlation_edge_index_keeps_source_when_no_edges():
    returns_matrix = np.asarray(
        [
            [0.01, 0.0, 0.0, 0.0],
            [0.0, 0.02, 0.0, 0.0],
        ],
        dtype=np.float32,
    )

    edge_index, report = gnn_batch_runtime.build_correlation_edge_index(
        returns_matrix,
        threshold=0.99,
        top_k=0,
    )

    assert edge_index.shape == (2, 0)
    assert report["n_edges"] == 0
    assert report["edge_source"] == "price_correlation_v1"


def test_multi_similarity_graph_is_production_edge_context_not_selector():
    returns_matrix = np.asarray(
        [
            [0.01, 0.02, 0.03, 0.04],
            [0.011, 0.021, 0.031, 0.041],
            [-0.04, -0.03, -0.02, -0.01],
        ],
        dtype=np.float32,
    )
    node_features = np.asarray(
        [
            [1.0, 0.2],
            [0.98, 0.22],
            [-0.4, 1.0],
        ],
        dtype=np.float32,
    )

    edge_index, report = gnn_batch_runtime.build_multi_similarity_edge_index(
        returns_matrix,
        node_features,
        context_records=[
            {
                "strategy_hit_vector": {"trend": 1.0, "value": 0.0},
                "strategy_affinity_vector": {"trend": 90.0, "value": 10.0},
                "family_affinity_vector": {"momentum": 80.0},
                "sector_factor": {
                    "sector_key": "semiconductor",
                    "sector_encoded": 1.0,
                    "market_cap_bucket": 3.0,
                    "sector_peer_return_5d": 0.02,
                    "stock_vs_sector": 0.01,
                },
                "finlab_chip_flow": {"foreign_net": 1200.0, "trust_net": 100.0, "dealer_net": 20.0},
                "regime": {"risk_score": 0.4, "retail_pct": 0.1},
            },
            {
                "strategy_hit_vector": {"trend": 1.0, "value": 0.0},
                "strategy_affinity_vector": {"trend": 85.0, "value": 15.0},
                "family_affinity_vector": {"momentum": 75.0},
                "sector_factor": {
                    "sector_key": "semiconductor",
                    "sector_encoded": 1.0,
                    "market_cap_bucket": 3.0,
                    "sector_peer_return_5d": 0.021,
                    "stock_vs_sector": 0.012,
                },
                "finlab_chip_flow": {"foreign_net": 1100.0, "trust_net": 90.0, "dealer_net": 15.0},
                "regime": {"risk_score": 0.45, "retail_pct": 0.12},
            },
            {
                "strategy_hit_vector": {"trend": 0.0, "value": 1.0},
                "strategy_affinity_vector": {"trend": 5.0, "value": 88.0},
                "family_affinity_vector": {"value": 82.0},
                "sector_factor": {
                    "sector_key": "financial",
                    "sector_encoded": 7.0,
                    "market_cap_bucket": 2.0,
                    "sector_peer_return_5d": -0.01,
                    "stock_vs_sector": -0.02,
                },
                "finlab_chip_flow": {"foreign_net": -800.0, "trust_net": -40.0, "dealer_net": -10.0},
                "regime": {"risk_score": 0.7, "retail_pct": 0.5},
            },
        ],
    )

    assert edge_index.shape[0] == 2
    assert report["edge_source"] == "multi_similarity_graph_v1"
    assert report["production_edge_replaces"] == "price_correlation_v1"
    assert report["allowed_use"] == "production_gnn_edge_context"
    assert report["production_edge_active"] is True
    assert report["selector"] is False
    assert report["top_k"] is None
    assert report["edge_count"] >= 0
    assert report["component_count"] >= 1
    assert report["avg_degree"] >= 0
    assert report["source_coverage"]["return_correlation"] is True
    assert report["source_coverage"]["feature_similarity"] is True
    assert report["source_coverage"]["strategy_co_hit"] is True
    assert report["source_coverage"]["sector_factor_similarity"] is True
    assert report["source_coverage"]["finlab_chip_flow_similarity"] is True
    assert report["source_coverage"]["regime_co_movement"] is True
    assert "selected" not in report
    assert "BUY" not in report
    assert "shadow_edge_experiment" not in report


def test_graphsage_artifact_requires_pt_batch_context_path(monkeypatch):
    gnn_batch_runtime.clear_graphsage_artifact_cache()
    monkeypatch.setattr(
        model_pool,
        "load_pool",
        lambda: {
            "models": {
                "GNN": {
                    "status": "active",
                    "version": "v1",
                    "gcs_path": "universal/gnn/v1.joblib",
                }
            }
        },
    )

    with pytest.raises(RuntimeError, match="GraphSAGE .* batch-context artifact"):
        gnn_batch_runtime.load_graphsage_artifact()


def test_graphsage_standardizes_features_from_artifact_metadata():
    node_features = np.asarray(
        [
            [3.0, 10.0],
            [5.0, 14.0],
        ],
        dtype=np.float32,
    )

    out = gnn_batch_runtime._standardize_node_features(
        node_features,
        {
            "feature_standardization": {
                "method": "robust_median_iqr",
                "medians": [1.0, 2.0],
                "scales": [2.0, 4.0],
            }
        },
    )

    np.testing.assert_allclose(
        out,
        np.asarray(
            [
                [1.0, 2.0],
                [2.0, 3.0],
            ],
            dtype=np.float32,
        ),
    )


def test_graphsage_standardization_rejects_width_mismatch():
    node_features = np.asarray([[3.0, 10.0]], dtype=np.float32)

    with pytest.raises(RuntimeError, match="standardization width mismatch"):
        gnn_batch_runtime._standardize_node_features(
            node_features,
            {
                "feature_standardization": {
                    "medians": [1.0],
                    "scales": [2.0],
                }
            },
        )


def test_graphsage_standardization_applies_artifact_clip_value():
    node_features = np.asarray([[101.0, -99.0]], dtype=np.float32)

    out = gnn_batch_runtime._standardize_node_features(
        node_features,
        {
            "feature_standardization": {
                "medians": [1.0, 1.0],
                "scales": [1.0, 1.0],
                "clip_value": 8.0,
            }
        },
    )

    np.testing.assert_allclose(out, np.asarray([[8.0, -8.0]], dtype=np.float32))


# ---------------------------------------------------------------------------
# Card #995: Online GNN inference full-market graph parity & RED regressions
# ---------------------------------------------------------------------------


def _build_multi_day_prep_bucket(
    *,
    dates: tuple[str, ...],
    n_full: int,
    n_features: int,
    feature_names: list[str],
    seed: int = 20261221,
):
    import hashlib
    import io
    import json

    rng = np.random.default_rng(seed)
    all_symbols = [f"{1000 + i:04d}" for i in range(n_full)]
    # Create 2 shards to verify multi-shard ordering + SHA-256 verification.
    split = n_full // 2
    shard_groups = [all_symbols[:split], all_symbols[split:]]
    day_matrices: dict[str, dict[str, np.ndarray]] = {}
    for d in dates:
        mat = rng.standard_normal((n_full, n_features)).astype(np.float32)
        day_matrices[d] = {sym: mat[idx] for idx, sym in enumerate(all_symbols)}

    objects: dict[str, bytes] = {}
    sources_by_date: dict[str, dict] = {}
    for d in dates:
        prefix = f"universal/oof_forward_prep_v2/{d}-card995test"
        names_path = f"{prefix}/prep/feature_names.json"
        names_bytes = json.dumps(feature_names).encode("utf-8")
        output_checksums: dict[str, str] = {
            names_path: hashlib.sha256(names_bytes).hexdigest(),
        }
        objects[names_path] = names_bytes
        for shard_idx, syms in enumerate(shard_groups):
            shard_path = f"{prefix}/prep/batch_{shard_idx}.npz"
            # Include one earlier date row per stock so signal_date filtering is exercised.
            rows_x = []
            rows_sym = []
            rows_date = []
            rows_sec = []
            for sym in syms:
                rows_x.append(day_matrices[d][sym] * 0.5)
                rows_sym.append(sym)
                rows_date.append("2026-12-18")
                rows_sec.append("unknown")
                rows_x.append(day_matrices[d][sym])
                rows_sym.append(sym)
                rows_date.append(d)
                rows_sec.append("unknown")
            buf = io.BytesIO()
            np.savez_compressed(
                buf,
                X=np.asarray(rows_x, dtype=np.float32),
                symbols=np.asarray(rows_sym),
                dates=np.asarray(rows_date),
                sectors=np.asarray(rows_sec),
            )
            raw = buf.getvalue()
            objects[shard_path] = raw
            output_checksums[shard_path] = hashlib.sha256(raw).hexdigest()

        receipt = {
            "business_date": d,
            "output_gcs_prefix": prefix,
            "status": "ready",
            "training_dispatched": False,
            "feature_semantic_version": "formal137-pit-asof-source-quality-v3",
            "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
            "batch_count": len(shard_groups),
            "feature_names_path": names_path,
            "output_checksums": output_checksums,
        }
        receipt["receipt_checksum"] = hashlib.sha256(
            json.dumps(receipt, sort_keys=True).encode("utf-8")
        ).hexdigest()
        objects[f"{prefix}/prep/immutable_receipt.json"] = json.dumps(receipt).encode("utf-8")
        sources_by_date[d] = {
            "schema_version": "timexer-feature-source-v1",
            "signal_date": d,
            "status": "ready",
            "training_dispatched": False,
            "source_gcs_prefix": prefix,
            "source_receipt_checksum": receipt["receipt_checksum"],
            "feature_semantic_version": "formal137-pit-asof-source-quality-v3",
        }

    class _FakeBucket:
        def __init__(self):
            self.downloads: list[str] = []

        def blob(self, path: str):
            bucket = self

            class _Blob:
                def download_as_bytes(self) -> bytes:
                    bucket.downloads.append(path)
                    return objects[path]

            return _Blob()

    return _FakeBucket(), objects, sources_by_date, all_symbols, day_matrices


def _make_seeded_graphsage_artifact(feature_names: list[str], *, top_k: int = 8, threshold: float = 0.25):
    import torch
    from app.gnn_graph_contract import GNN_GRAPH_SEMANTIC_VERSION

    torch.manual_seed(995)
    n_features = len(feature_names)
    model = gnn_batch_runtime._build_graphsage_ranker(
        {"n_features": n_features, "hidden_dim": 32, "dropout": 0.0}
    )
    model.eval()
    metadata = {
        "model_name": "GNN",
        "version": "v20261221-card995",
        "checksum": "sha256:" + "a" * 64,
        "feature_names": list(feature_names),
        "feature_semantic_version": "formal131-without-unverified-daily-owners-v1",
        "architecture": {"type": "graphsage", "n_features": n_features, "hidden_dim": 32, "dropout": 0.0},
        "graph_context": {
            "semantic_version": GNN_GRAPH_SEMANTIC_VERSION,
            "top_k": top_k,
            "threshold": threshold,
        },
        "feature_standardization": {
            "method": "robust_median_iqr",
            "medians": [0.0] * n_features,
            "scales": [1.0] * n_features,
            "clip_value": 8.0,
        },
    }
    return gnn_batch_runtime.GraphSAGEArtifact(
        model=model,
        metadata=metadata,
        source_path="universal/gnn/v20261221-card995.pt",
        version="v20261221-card995",
    )


def _rank_order(score_by_symbol: dict[str, float]) -> list[str]:
    return [sym for sym, _ in sorted(score_by_symbol.items(), key=lambda kv: (-kv[1], kv[0]))]


def test_card995_full_market_graph_exact_rank_parity_across_three_days_and_candidate_only_fails_red(monkeypatch):
    """Card #995 Points 1, 3, 4:
    - Full-market online GNN (both R33 PREP_VIEWS & sealed feature_source paths, plus shadow GNN)
      matches full-market graph rankings 100% identically across 2026-12-21..2026-12-23 while
      returning ONLY candidate scores.
    - Reverting to candidate-only graph produces strictly different rankings (RED regression proof).
    """
    pytest.importorskip("torch")
    pytest.importorskip("torch_geometric")
    from types import SimpleNamespace
    from app import batch_prediction, r33_prep_rows
    from app.features import FEATURE_COLS
    from app.formal_feature_contract import FEATURE131_SEMANTIC, FEATURES131, FEATURES131_SHA256

    gnn_batch_runtime.clear_graphsage_artifact_cache()
    dates = ("2026-12-21", "2026-12-22", "2026-12-23")
    feature_names_137 = list(FEATURE_COLS)
    feature_names_131 = list(FEATURES131)
    idx_131 = [feature_names_137.index(c) for c in feature_names_131]

    bucket, _objects, sources_by_date, all_symbols, day_matrices = _build_multi_day_prep_bucket(
        dates=dates,
        n_full=240,
        n_features=len(feature_names_137),
        feature_names=feature_names_137,
    )
    candidate_symbols = all_symbols[::3]  # 80 candidates out of 240 full-market stocks (~33%, matching 650/2040)
    artifact = _make_seeded_graphsage_artifact(feature_names_131, top_k=8, threshold=0.25)

    pool = {
        "models": {
            "GNN": {
                "status": "active",
                "version": artifact.version,
                "gcs_path": artifact.source_path,
            }
        }
    }
    monkeypatch.setattr(gnn_batch_runtime, "load_graphsage_artifact", lambda pool=None: artifact)
    monkeypatch.setattr(batch_prediction, "_runtime", lambda: (lambda **p: SimpleNamespace(**p), None))
    monkeypatch.setattr(batch_prediction, "_model_pool_status", lambda _p: {"GNN": "active"})

    def _make_payloads(day: str):
        return [
            {
                "symbol": sym,
                "stock_id": int(sym),
                "market": "TW",
                "prices": [],
                "indicators": [],
                "chips": [],
                "sentiment_scores": [],
                "market_env": {},
                "stock_meta": {},
                "runtime_options": {},
                "pit_contract_version": None,
            }
            for sym in candidate_symbols
        ]

    for day in dates:
        # Ground-truth full-market GraphSAGE scores on all 240 stocks
        full_x_131 = np.vstack([day_matrices[day][sym][idx_131] for sym in all_symbols]).astype(np.float32)
        gt_full_scores, _ = gnn_batch_runtime.predict_graphsage_scores(
            artifact,
            node_features=full_x_131,
            price_series=[],
            context_records=[{"sector_factor": {"sector_key": "unknown"}} for _ in all_symbols],
        )
        gt_cand_map = {
            sym: float(gt_full_scores[all_symbols.index(sym)])
            for sym in candidate_symbols
        }
        gt_cand_rank = _rank_order(gt_cand_map)

        # Path A: Direct sealed feature_source wrapped in timexer-feature-source-set-v1 + projection-v1
        wrapped_source = {
            "schema_version": "timexer-feature-source-set-v1",
            "sources": {
                FEATURE131_SEMANTIC: {
                    "schema_version": "timexer-feature-projection-v1",
                    "target_semantic": FEATURE131_SEMANTIC,
                    "feature_names_sha256": FEATURES131_SHA256,
                    "source": sources_by_date[day],
                }
            },
        }
        monkeypatch.setattr(
            batch_prediction,
            "_build_feature_batch_context",
            lambda req, _d=day: batch_prediction._FeatureBatchContext(
                req=req,
                x_latest=day_matrices[_d][req.symbol].reshape(1, -1),
                feature_names=feature_names_137,
            ),
        )
        res_direct = batch_prediction.predict_gnn_graphsage_batch(
            _make_payloads(day),
            pool_snapshot=pool,
            feature_source=wrapped_source,
            signal_date=day,
            require_full_market_graph=True,
            bucket=bucket,
        )
        assert res_direct["n_input"] == len(candidate_symbols)
        assert res_direct["n_success"] == len(candidate_symbols)
        assert res_direct["n_error"] == 0
        assert [r["symbol"] for r in res_direct["results"]] == candidate_symbols
        direct_map = {r["symbol"]: float(r["rank_score"]) for r in res_direct["results"]}
        assert _rank_order(direct_map) == gt_cand_rank, f"{day}: direct full-market rank mismatch"
        assert _rank_order(direct_map)[:30] == gt_cand_rank[:30]
        np.testing.assert_allclose(
            [direct_map[s] for s in candidate_symbols],
            [gt_cand_map[s] for s in candidate_symbols],
            atol=1e-6,
        )
        gc = res_direct["results"][0]["graph_context"]
        assert gc["graph_scope"] == "full_market_prep_universe"
        assert gc["n_nodes"] == 240
        assert gc["n_candidate_nodes"] == 80
        assert gc["n_background_nodes"] == 160
        assert gc["appended_missing_candidates"] == 0

        # Path B: R33 PREP_VIEWS bound in memory (0 extra GCS downloads!)
        views = r33_prep_rows.load_views(
            bucket,
            {"base": sources_by_date[day]},
            signal_date=day,
            symbols=candidate_symbols,
        )
        downloads_before_r33 = len(bucket.downloads)
        token = r33_prep_rows.PREP_VIEWS.set(views)
        try:
            res_r33 = batch_prediction.predict_gnn_graphsage_batch(
                _make_payloads(day),
                pool_snapshot=pool,
                require_full_market_graph=True,
            )
            # Also verify Active-8 shadow GNN uses the exact same full-market graph (even on a sub-chunk!)
            sub_chunk_syms = candidate_symbols[:25]
            shadow_contexts = [
                batch_prediction._FeatureBatchContext(
                    req=SimpleNamespace(symbol=sym, stock_id=int(sym), prices=[], stock_meta={}, market_env={}),
                    x_latest=day_matrices[day][sym].reshape(1, -1),
                    feature_names=feature_names_137,
                )
                for sym in sub_chunk_syms
            ]
            shadow_pool = {
                "active8_shadow_candidates": {
                    "GNN": {
                        "status": "challenger",
                        "production_effect": False,
                        "vote_weight": 0.0,
                        "version": artifact.version,
                        "gcs_path": artifact.source_path,
                        "metadata_path": "universal/gnn/metadata.json",
                        "serving_artifact_id": "art-gnn-1",
                        "checksum": artifact.metadata["checksum"],
                    }
                }
            }
            batch_prediction._apply_active8_shadow_feature_predictions(
                shadow_contexts,
                shadow_pool,
                require_full_market_graph=True,
            )
        finally:
            r33_prep_rows.PREP_VIEWS.reset(token)

        assert len(bucket.downloads) == downloads_before_r33, "R33 PREP_VIEWS path must perform 0 extra GCS reads"
        r33_map = {r["symbol"]: float(r["rank_score"]) for r in res_r33["results"]}
        assert _rank_order(r33_map) == gt_cand_rank, f"{day}: R33 PREP_VIEWS full-market rank mismatch"
        shadow_map = {ctx.req.symbol: float(ctx.challenger_rank_scores["GNN"]) for ctx in shadow_contexts}
        np.testing.assert_allclose(
            [shadow_map[s] for s in sub_chunk_syms],
            [gt_cand_map[s] for s in sub_chunk_syms],
            atol=1e-6,
        )

        # Card #995 Point 4 RED regression proof: reverting to candidate-only graph breaks rank parity!
        cand_only_x_131 = np.vstack([day_matrices[day][sym][idx_131] for sym in candidate_symbols]).astype(np.float32)
        cand_only_scores, cand_only_report = gnn_batch_runtime.predict_graphsage_scores(
            artifact,
            node_features=cand_only_x_131,
            price_series=[],
            context_records=[{"sector_factor": {"sector_key": "unknown"}} for _ in candidate_symbols],
        )
        assert cand_only_report["graph_scope"] == "candidate_batch_only"
        assert cand_only_report["n_nodes"] == 80
        cand_only_map = {sym: float(score) for sym, score in zip(candidate_symbols, cand_only_scores)}
        assert _rank_order(cand_only_map) != gt_cand_rank, (
            f"{day}: candidate-only graph unexpectedly matched full-market rank (test must fail RED on revert)"
        )


def test_card995_fail_closed_when_full_market_source_missing_or_tampered(monkeypatch):
    """Fail closed when require_full_market_graph=True has no PREP_VIEWS and no feature_source, or tampered shard."""
    pytest.importorskip("torch")
    pytest.importorskip("torch_geometric")
    from types import SimpleNamespace
    from app import batch_prediction
    from app.features import FEATURE_COLS
    from app.formal_feature_contract import FEATURES131

    gnn_batch_runtime.clear_graphsage_artifact_cache()
    feature_names_137 = list(FEATURE_COLS)
    feature_names_131 = list(FEATURES131)
    bucket, objects, sources_by_date, all_symbols, day_matrices = _build_multi_day_prep_bucket(
        dates=("2026-12-21",),
        n_full=20,
        n_features=len(feature_names_137),
        feature_names=feature_names_137,
    )
    artifact = _make_seeded_graphsage_artifact(feature_names_131, top_k=4, threshold=0.25)
    pool = {"models": {"GNN": {"status": "active", "version": artifact.version, "gcs_path": artifact.source_path}}}
    monkeypatch.setattr(gnn_batch_runtime, "load_graphsage_artifact", lambda pool=None: artifact)
    monkeypatch.setattr(batch_prediction, "_runtime", lambda: (lambda **p: SimpleNamespace(**p), None))
    monkeypatch.setattr(batch_prediction, "_model_pool_status", lambda _p: {"GNN": "active"})
    monkeypatch.setattr(
        batch_prediction,
        "_build_feature_batch_context",
        lambda req: batch_prediction._FeatureBatchContext(
            req=req,
            x_latest=day_matrices["2026-12-21"][req.symbol].reshape(1, -1),
            feature_names=feature_names_137,
        ),
    )

    payloads = [{"symbol": all_symbols[0], "stock_id": int(all_symbols[0]), "runtime_options": {}}]
    res_missing = batch_prediction.predict_gnn_graphsage_batch(
        payloads,
        pool_snapshot=pool,
        require_full_market_graph=True,
    )
    assert res_missing["n_error"] == 1
    assert "gnn_full_market_feature_source_required" in res_missing["results"][0]["error"]

    # Tampered shard must fail closed with checksum mismatch
    shard_key = next(k for k in objects if k.endswith("batch_0.npz"))
    objects[shard_key] = objects[shard_key] + b"corrupt"
    res_tampered = batch_prediction.predict_gnn_graphsage_batch(
        payloads,
        pool_snapshot=pool,
        feature_source=sources_by_date["2026-12-21"],
        signal_date="2026-12-21",
        require_full_market_graph=True,
        bucket=bucket,
    )
    assert res_tampered["n_error"] == 1
    assert "gnn_full_market_shard_checksum_mismatch" in res_tampered["results"][0]["error"]


def test_card995_modal_app_wires_require_full_market_graph_for_active_and_shadow_gnn():
    from pathlib import Path

    modal_src = (Path(__file__).resolve().parents[1] / "modal_app.py").read_text(encoding="utf-8")
    assert 'if "GNN" in active8_shadow_identities:' in modal_src
    assert '"require_full_market_graph": True' in modal_src
    assert "require_full_market_graph=True" in modal_src
    assert 'feature_source=payload.get("timexer_feature_source")' in modal_src
