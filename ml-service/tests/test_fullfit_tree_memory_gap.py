"""Card #195 Parts A & D tests: full-fit tree memory invariants, bit-exact parity, and TabM holdout cap."""
from __future__ import annotations

import gc
import io
import json
import tracemalloc
from datetime import date, timedelta
from types import SimpleNamespace

import numpy as np
import pytest

from app import gcs_batch_io, universal_training as ut
from app.artifact_runtime_versions import load_tree_artifact_with_health
from app.purged_cv import purged_explicit_walk_forward_indices, purged_train_test_split
from app.use_cases import UniversalTrainRequest


class _FakeBlob:
    def __init__(self, store: _FakeBucket, key: str):
        self._store = store
        self.name = key
        self.generation = 1765000000000001
        self.size = len(store.objects[key]) if key in store.objects else 0

    def exists(self, **kwargs) -> bool:
        return self.name in self._store.objects

    def reload(self, **kwargs) -> None:
        if self.name not in self._store.objects:
            raise FileNotFoundError(self.name)
        self.size = len(self._store.objects[self.name])

    def download_as_bytes(self, **kwargs) -> bytes:
        return self._store.objects[self.name]

    def download_as_text(self, **kwargs) -> str:
        return self._store.objects[self.name].decode("utf-8")

    def upload_from_string(self, data, **kwargs) -> None:
        self._store.objects[self.name] = data.encode("utf-8") if isinstance(data, str) else bytes(data)

    def upload_from_file(self, stream, **kwargs) -> None:
        self._store.objects[self.name] = stream.read()


class _FakeBucket:
    def __init__(self, name: str = "test-bucket"):
        self.name = name
        self.objects: dict[str, bytes] = {}

    def blob(self, key: str) -> _FakeBlob:
        return _FakeBlob(self, key)


def _make_synthetic_23_batches(
    *,
    n_batches: int = 23,
    rows_per_batch: int = 1000,
    n_features: int = 131,
    seed: int = 195,
) -> tuple[_FakeBucket, list[str], dict[str, np.ndarray], int]:
    """Build 23 realistic float64 + object-array prep batches."""
    rng = np.random.default_rng(seed)
    total_rows = n_batches * rows_per_batch
    n_days = 100
    days = [str(date(2026, 1, 1) + timedelta(days=i)) for i in range(n_days)]
    known_days = [str(date.fromisoformat(d) + timedelta(days=5)) for d in days]
    rows_per_day = total_rows // n_days
    assert total_rows == n_days * rows_per_day

    dates_all = np.repeat(np.asarray(days, dtype=object), rows_per_day)
    known_all = np.repeat(np.asarray(known_days, dtype=object), rows_per_day)
    symbols_all = np.tile(np.asarray([f"S{i:04d}" for i in range(rows_per_day)], dtype=object), n_days)
    markets_all = np.repeat(np.asarray(["TWSE"], dtype=object), total_rows)
    X_all = rng.standard_normal((total_rows, n_features)).astype(np.float64)
    # Signal tied to first 3 features so trees learn non-trivial deterministic splits
    signal = 0.5 * X_all[:, 0] - 0.3 * X_all[:, 1] + 0.2 * X_all[:, 2] + 0.4 * rng.standard_normal(total_rows)
    target_returns_all = signal.astype(np.float64)
    y_all = np.clip(0.5 + 0.1 * signal, 0.0, 1.0).astype(np.float64)
    feature_names = [f"f_{i:03d}" for i in range(n_features)]

    bucket = _FakeBucket()
    bucket.objects["universal/prep/feature_names.json"] = json.dumps(feature_names).encode("utf-8")
    batch_keys: list[str] = []
    for b in range(n_batches):
        lo = b * rows_per_batch
        hi = lo + rows_per_batch
        buf = io.BytesIO()
        np.savez(
            buf,
            X=X_all[lo:hi],
            y=y_all[lo:hi],
            target_returns=target_returns_all[lo:hi],
            dates=dates_all[lo:hi],
            symbols=symbols_all[lo:hi],
            markets=markets_all[lo:hi],
            label_known_dates=known_all[lo:hi],
            missingness_rates=np.zeros(n_features, dtype=np.float64),
        )
        key = f"universal/prep/batch_{b}.npz"
        bucket.objects[key] = buf.getvalue()
        batch_keys.append(key)

    arrays = {
        "X": X_all,
        "y": y_all,
        "target_returns": target_returns_all,
        "dates": dates_all,
        "symbols": symbols_all,
        "markets": markets_all,
        "label_known_dates": known_all,
    }
    return bucket, batch_keys, arrays, X_all.nbytes


def _reference_legacy_fit(
    arrays: dict[str, np.ndarray],
    *,
    model_name: str,
    full_fit: bool,
    walk_forward: bool = False,
    scope_signal_max: str | None = None,
    scope_known_max: str | None = None,
):
    from app.full_fit_scope import row_mask
    from app.purged_cv import dynamic_embargo_days

    X = arrays["X"].copy()
    target_returns = arrays["target_returns"].copy()
    dates = arrays["dates"].copy()
    markets = arrays["markets"].copy()
    known = arrays["label_known_dates"].copy()

    if scope_signal_max or scope_known_max:
        mask = row_mask(
            {
                "generation_mode": "local_full_fit",
                "run_date": scope_known_max,
                "signal_date_max": scope_signal_max,
                "label_known_at_max": scope_known_max,
            },
            dates,
            known,
        )
        X, target_returns, dates, markets, known = (
            X[mask], target_returns[mask], dates[mask], markets[mask], known[mask]
        )

    y = ut.recompute_global_cross_sectional_rank(target_returns, dates, markets)
    if walk_forward:
        tr_idx, te_idx, _ = purged_explicit_walk_forward_indices(
            dates,
            train_start="2026-01-01",
            train_end="2026-03-15",
            test_start="2026-03-16",
            test_end="2026-04-10",
            label_horizon_days=5,
            label_known_dates=known,
        )
        X_train, y_train = X[tr_idx], y[tr_idx]
        X_test, y_test = X[te_idx], y[te_idx]
    else:
        embargo_days = dynamic_embargo_days(len(np.unique(dates)), base_days=10, embargo_pct=0.02, max_days=20)
        X_train, y_train, _, X_test, y_test, _ = purged_train_test_split(
            X, y, dates, test_ratio=0.2, embargo_days=embargo_days
        )

    if model_name == "ExtraTrees":
        from sklearn.ensemble import ExtraTreesRegressor

        def _make():
            return ExtraTreesRegressor(
                n_estimators=300,
                max_depth=8,
                min_samples_split=10,
                min_samples_leaf=5,
                max_features="sqrt",
                bootstrap=True,
                random_state=42,
                n_jobs=2,
            )
    else:
        import lightgbm as lgb

        def _make():
            return lgb.LGBMRegressor(
                n_estimators=300,
                max_depth=6,
                learning_rate=0.03,
                objective="regression",
                num_leaves=63,
                subsample=0.8,
                subsample_freq=1,
                colsample_bytree=0.8,
                min_child_samples=20,
                random_state=42,
                verbose=-1,
                n_jobs=2,
                force_col_wise=True,
            )

    val_model = _make()
    val_model.fit(X_train, y_train)
    oos_pred = np.asarray(val_model.predict(X_test), dtype=float)
    final_model = val_model
    if full_fit:
        final_model = _make()
        final_model.fit(X, y)
    median_src = X if full_fit else X_train
    ref_medians_arr = np.nanmedian(median_src, axis=0)
    ref_medians = {
        f"f_{i:03d}": float(ref_medians_arr[i]) if not np.isnan(ref_medians_arr[i]) else 0.0
        for i in range(median_src.shape[1])
    }
    return oos_pred, final_model, len(X), len(X_train), len(X_test), ref_medians


@pytest.mark.parametrize("scenario", ["fullfit_extratrees", "fullfit_lightgbm", "fold_both"])
def test_a1_a7_memory_cache_and_bit_exact_parity(monkeypatch, tmp_path, scenario):
    """Design §4 Assertions 1, 2, 3 across 23 batches (ExtraTrees child, LightGBM child, fold)."""
    if scenario in {"fullfit_lightgbm", "fold_both"}:
        pytest.importorskip("lightgbm")

    # 23 * 2,000 * 131 float64 = ~46.0 MiB single X (dominates Python overhead so M2/M3 break peak ratio)
    bucket, batch_keys, arrays, single_x_bytes = _make_synthetic_23_batches(
        n_batches=23, rows_per_batch=2000, n_features=131
    )

    # Pre-compute reference models before clearing arrays
    ref_models = {}
    ref_oos = {}
    ref_medians = {}
    if scenario == "fullfit_extratrees":
        ref_oos["ExtraTrees"], ref_models["ExtraTrees"], ref_rows, ref_tr, ref_te, ref_medians["ExtraTrees"] = (
            _reference_legacy_fit(arrays, model_name="ExtraTrees", full_fit=True)
        )
    elif scenario == "fullfit_lightgbm":
        ref_oos["LightGBM"], ref_models["LightGBM"], ref_rows, ref_tr, ref_te, ref_medians["LightGBM"] = (
            _reference_legacy_fit(arrays, model_name="LightGBM", full_fit=True)
        )
    else:
        for m in ("ExtraTrees", "LightGBM"):
            ref_oos[m], ref_models[m], ref_rows, ref_tr, ref_te, ref_medians[m] = _reference_legacy_fit(
                arrays, model_name=m, full_fit=False, walk_forward=True
            )
    del arrays
    gc.collect()

    monkeypatch.setenv("STOCKVISION_GCS_BATCH_CACHE_DIR", str(tmp_path / "disk_cache"))
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "31582315" + "0" * 32)
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {"prep_batch_count": 23})
    gcs_batch_io.clear_gcs_batch_cache()

    # A2 prewarm: disk-only, must leave _BLOB_BYTES_CACHE empty
    prewarmed = gcs_batch_io.prewarm_disk_cache_blobs(bucket, [(k, None) for k in batch_keys], max_workers=4)
    assert prewarmed["objects"] == 23
    assert prewarmed["missing_objects"] == []
    assert gcs_batch_io._BLOB_BYTES_CACHE == {}

    if scenario == "fullfit_extratrees":
        req = UniversalTrainRequest(
            batch_count=23,
            models_filter=["ExtraTrees"],
            skip_feature_pool=True,
            skip_weekly_backup=True,
            disable_stale_prep_guard=True,
            enable_model_cpcv=False,
            generation_mode="local_full_fit",
            run_date="2026-04-20",
            output_model_version="test-et-195",
        )
    elif scenario == "fullfit_lightgbm":
        req = UniversalTrainRequest(
            batch_count=23,
            models_filter=["LightGBM"],
            skip_feature_pool=True,
            skip_weekly_backup=True,
            disable_stale_prep_guard=True,
            enable_model_cpcv=False,
            generation_mode="local_full_fit",
            run_date="2026-04-20",
            output_model_version="test-lgbm-195",
        )
    else:
        req = UniversalTrainRequest(
            batch_count=23,
            models_filter=["ExtraTrees", "LightGBM"],
            skip_feature_pool=True,
            skip_weekly_backup=True,
            disable_stale_prep_guard=True,
            enable_model_cpcv=False,
            generation_mode="purged_oof",
            cohort_id="cohort-test-195",
            fold_id="w6",
            train_start="2026-01-01",
            train_end="2026-03-15",
            test_start="2026-03-16",
            test_end="2026-04-10",
            window_id=6,
            output_model_version="test-fold-195",
        )

    gc.collect()
    tracemalloc.start()
    try:
        res = ut.train_universal_from_gcs(req)
        _, peak_bytes = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    # Assertion 1: _BLOB_BYTES_CACHE remains empty (A1 + A2)
    assert gcs_batch_io._BLOB_BYTES_CACHE == {}, (
        f"_BLOB_BYTES_CACHE leaked {len(gcs_batch_io._BLOB_BYTES_CACHE)} entries"
    )

    # Assertion 2: tracemalloc peak bounded tightly (catches M2 retaining all_X and M3 omitting A5 del)
    ratio = peak_bytes / single_x_bytes
    max_ratio = 1.40 if scenario == "fullfit_extratrees" else 1.85
    assert ratio <= max_ratio, (
        f"{scenario}: tracemalloc peak {peak_bytes/2**20:.1f} MiB = {ratio:.2f}x single X "
        f"({single_x_bytes/2**20:.1f} MiB) exceeded {max_ratio:.2f}x"
    )

    # Assertion 3: Bit-exact parity (OOS predictions + model trees/booster + manifest counts)
    oos_path = res["oos_artifact"]["path"]
    oos_npz = np.load(io.BytesIO(bucket.objects[oos_path]), allow_pickle=True)
    oos_names = [str(n) for n in oos_npz["model_names"].tolist()]
    oos_mat = oos_npz["pred_matrix"]
    for m_name, expected_pred in ref_oos.items():
        actual_pred = oos_mat[oos_names.index(m_name)]
        expected_clipped = np.clip(np.asarray(expected_pred, dtype=float).reshape(-1), 0.0, 1.0)
        if m_name == "ExtraTrees":
            # sklearn ExtraTreesRegressor(n_jobs=2).predict accumulates trees in thread-completion
            # order (up to ~2 ULP = 4.4e-16 even on repeated calls to the exact same model);
            # exact tree array parity is enforced bit-for-bit below (threshold/value/feature).
            max_diff = float(np.max(np.abs(actual_pred - expected_clipped)))
            assert max_diff <= 1e-14, f"{scenario} ExtraTrees OOS max_abs_diff={max_diff}"
        else:
            assert np.array_equal(actual_pred, expected_clipped), f"{scenario} {m_name} OOS predictions differ"

    for m_name, ref_m in ref_models.items():
        gcs_path = res["artifact_registrations"][m_name]["gcs_path"]
        actual_m, health = load_tree_artifact_with_health(
            bucket.objects[gcs_path], artifact_name=gcs_path
        )
        assert health["status"] == "ok", health
        if m_name == "ExtraTrees":
            assert len(actual_m.estimators_) == len(ref_m.estimators_)
            for idx, (t_act, t_ref) in enumerate(zip(actual_m.estimators_, ref_m.estimators_)):
                assert np.array_equal(t_act.tree_.threshold, t_ref.tree_.threshold), f"tree {idx} threshold mismatch"
                assert np.array_equal(t_act.tree_.value, t_ref.tree_.value), f"tree {idx} value mismatch"
                assert np.array_equal(t_act.tree_.feature, t_ref.tree_.feature), f"tree {idx} feature mismatch"
        else:
            assert actual_m.model_to_string() == ref_m.booster_.model_to_string()
        # Metadata feature_medians must be bit-exact identical to float64 reference (必修 1)
        meta_path = res["artifact_registrations"][m_name]["metadata_path"]
        meta_doc = json.loads(bucket.objects[meta_path].decode("utf-8"))
        assert meta_doc["feature_medians"] == ref_medians[m_name], (
            f"{scenario} {m_name} feature_medians drifted from float64 reference"
        )

    manifest = json.loads(bucket.objects[res["training_manifest_path"]].decode("utf-8"))
    assert manifest["dataset"]["rows"] == ref_rows
    assert manifest["dataset"]["validation_train_rows"] == ref_tr
    assert manifest["dataset"]["test_rows"] == ref_te
    assert manifest["dataset"]["train_rows"] == (ref_rows if scenario.startswith("fullfit_") else ref_tr)


@pytest.mark.parametrize("model_name", ["ExtraTrees", "LightGBM"])
def test_a4_non_trivial_scope_mask_streaming_is_bit_exact(monkeypatch, tmp_path, model_name):
    """When scope_mask excludes ~20% of rows, two-pass streaming still matches legacy bit-for-bit (incl. medians)."""
    if model_name == "LightGBM":
        pytest.importorskip("lightgbm")
    bucket, _, arrays, _ = _make_synthetic_23_batches(n_batches=5, rows_per_batch=400, n_features=20, seed=7)
    sig_max = "2026-03-20"
    known_max = "2026-03-25"
    ref_oos, ref_m, ref_rows, ref_tr, ref_te, ref_medians = _reference_legacy_fit(
        arrays,
        model_name=model_name,
        full_fit=True,
        scope_signal_max=sig_max,
        scope_known_max=known_max,
    )
    assert ref_rows < len(arrays["X"])

    monkeypatch.setenv("STOCKVISION_GCS_BATCH_CACHE_DIR", str(tmp_path / "disk_cache"))
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {"prep_batch_count": 5})
    gcs_batch_io.clear_gcs_batch_cache()

    req = UniversalTrainRequest(
        batch_count=5,
        models_filter=[model_name],
        skip_feature_pool=True,
        skip_weekly_backup=True,
        disable_stale_prep_guard=True,
        enable_model_cpcv=False,
        generation_mode="local_full_fit",
        run_date=known_max,
        signal_date_max=sig_max,
        label_known_at_max=known_max,
        output_model_version=f"test-scope-195-{model_name.lower()}",
    )
    res = ut.train_universal_from_gcs(req)
    assert gcs_batch_io._BLOB_BYTES_CACHE == {}
    oos_npz = np.load(io.BytesIO(bucket.objects[res["oos_artifact"]["path"]]), allow_pickle=True)
    oos_names = [str(n) for n in oos_npz["model_names"].tolist()]
    actual_pred = oos_npz["pred_matrix"][oos_names.index(model_name)]
    expected_clipped = np.clip(np.asarray(ref_oos, dtype=float).reshape(-1), 0.0, 1.0)
    gcs_path = res["artifact_registrations"][model_name]["gcs_path"]
    if model_name == "ExtraTrees":
        assert float(np.max(np.abs(actual_pred - expected_clipped))) <= 1e-14
        actual_m, health = load_tree_artifact_with_health(
            bucket.objects[gcs_path], artifact_name=gcs_path
        )
        assert health["status"] == "ok", health
        assert len(actual_m.estimators_) == len(ref_m.estimators_)
        for t_act, t_ref in zip(actual_m.estimators_, ref_m.estimators_):
            assert np.array_equal(t_act.tree_.threshold, t_ref.tree_.threshold)
            assert np.array_equal(t_act.tree_.value, t_ref.tree_.value)
            assert np.array_equal(t_act.tree_.feature, t_ref.tree_.feature)
    else:
        assert np.array_equal(actual_pred, expected_clipped)
        actual_m, health = load_tree_artifact_with_health(
            bucket.objects[gcs_path], artifact_name=gcs_path
        )
        assert health["status"] == "ok", health
        assert actual_m.model_to_string() == ref_m.booster_.model_to_string()

    meta_doc = json.loads(bucket.objects[res["artifact_registrations"][model_name]["metadata_path"]].decode("utf-8"))
    assert meta_doc["feature_medians"] == ref_medians

    manifest = json.loads(bucket.objects[res["training_manifest_path"]].decode("utf-8"))
    assert manifest["dataset"]["rows"] == ref_rows
    assert manifest["dataset"]["validation_train_rows"] == ref_tr
    assert manifest["dataset"]["test_rows"] == ref_te


def test_streamed_f64_medians_multi_chunk_exact(monkeypatch, tmp_path):
    """Multi-chunk float64 median streaming produces bit-exact results identical to single-matrix nanmedian."""
    bucket, batch_keys, arrays, _ = _make_synthetic_23_batches(n_batches=5, rows_per_batch=200, n_features=20, seed=11)
    monkeypatch.setenv("STOCKVISION_GCS_BATCH_CACHE_DIR", str(tmp_path / "disk_cache"))
    gcs_batch_io.clear_gcs_batch_cache()
    gens: dict[str, str] = {}
    for _ in ut._iter_prep_blobs(bucket, batch_keys, lookahead=2, recorded_generations=gens):
        pass
    # Force 4 chunks (5 cols each: 1000 rows * 8B * 5 = 40,000B)
    medians, passes = ut._stream_float64_columnwise_nanmedian(
        bucket,
        batch_keys,
        scope_mask=np.ones(len(arrays["X"]), dtype=bool),
        scope_all_true=True,
        keep_idx=None,
        total_rows=len(arrays["X"]),
        n_selected_features=20,
        expected_generations=gens,
        target_chunk_bytes=40_000,
    )
    assert passes == 4
    expected = np.nanmedian(arrays["X"], axis=0)
    assert np.array_equal(medians, expected)


@pytest.mark.parametrize("bump_on_reload_call", [2, 3])
def test_streaming_fails_closed_on_gcs_generation_change(monkeypatch, tmp_path, bump_on_reload_call):
    """CR 必修 3: mutating a prep batch's GCS generation between streaming passes fails closed."""
    bucket, _, _, _ = _make_synthetic_23_batches(n_batches=3, rows_per_batch=500, n_features=10, seed=19)
    target_key = "universal/prep/batch_1.npz"
    reload_counts = {target_key: 0}
    orig_blob = bucket.blob

    def _mutating_blob(key: str):
        b = orig_blob(key)
        if key == target_key:
            orig_reload = b.reload

            def _reload(**kw):
                orig_reload(**kw)
                reload_counts[target_key] += 1
                if reload_counts[target_key] >= bump_on_reload_call:
                    b.generation = 1765000000009999

            b.reload = _reload
        return b

    bucket.blob = _mutating_blob  # type: ignore[method-assign]
    monkeypatch.setenv("STOCKVISION_GCS_BATCH_CACHE_DIR", str(tmp_path / "disk_cache"))
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {"prep_batch_count": 3})
    gcs_batch_io.clear_gcs_batch_cache()

    req = UniversalTrainRequest(
        batch_count=3,
        models_filter=["ExtraTrees"],
        skip_feature_pool=True,
        skip_weekly_backup=True,
        disable_stale_prep_guard=True,
        enable_model_cpcv=False,
        generation_mode="local_full_fit",
        run_date="2026-04-20",
        output_model_version="test-gen-drift-195",
    )
    with pytest.raises(RuntimeError, match=r"prep_batch_generation_changed:universal/prep/batch_1\.npz"):
        ut.train_universal_from_gcs(req)


def test_part_d_tabm_fullfit_caps_holdout_fit_while_refitting_all_rows(monkeypatch):
    """Card #195 Part D: full-fit TabM caps holdout_fit at DEFAULT_MAX_ROWS while refitting 100% of rows."""
    pytest.importorskip("torch")
    pytest.importorskip("tabm")
    import torch
    from app import tabm_training as tabm

    torch.set_num_threads(2)
    rng = np.random.default_rng(195)
    days = [str(date(2026, 1, 1) + timedelta(days=i)) for i in range(60)]
    dates = np.repeat(days, 20)
    known = np.repeat([str(date.fromisoformat(d) + timedelta(days=5)) for d in days], 20)
    data = SimpleNamespace(
        X=rng.normal(size=(1200, 3)).astype(np.float32),
        y=rng.random(1200).astype(np.float32),
        target_returns=rng.normal(size=1200).astype(np.float32),
        dates=dates,
        label_known_dates=known,
        sectors=np.tile(["A", "B"], 600),
        symbols=np.tile([str(i) for i in range(20)], 60),
        markets=np.repeat("LISTED", 1200),
        feature_names=["f0", "f1", "f2"],
        source="local-fixture",
    )

    monkeypatch.setattr(tabm, "DEFAULT_MAX_ROWS", 400)
    monkeypatch.setattr(tabm, "_get_bucket", lambda: object())
    monkeypatch.setattr(tabm, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setattr(tabm, "load_tabular_dataset", lambda _: data)
    monkeypatch.setattr(
        tabm,
        "_save_artifact",
        lambda *, model, metadata, **kw: {
            "artifact_path": "local.pt",
            "metadata_path": "local.json",
            "checksum": "local",
            "metadata": metadata,
        },
    )

    res = tabm.train_tabm_universal(
        {"epochs": 1, "batch_size": 128, "run_date": "2026-03-10", "seed": 42, "generation_mode": "local_full_fit"}
    )
    meta = res["metadata"]
    assert meta["validation_train_sample_count"] == 400, (
        f"Expected holdout fit capped at DEFAULT_MAX_ROWS=400, got {meta['validation_train_sample_count']}"
    )
    assert meta["sample_count"] == 1200
    assert meta["deployment_fit"]["performed"] is True

    # Explicit max_rows truncation on full_fit must still fail closed
    with pytest.raises(ValueError, match="deployment_refit_row_truncation_forbidden"):
        tabm.train_tabm_universal(
            {
                "epochs": 1,
                "batch_size": 128,
                "run_date": "2026-03-10",
                "seed": 42,
                "generation_mode": "local_full_fit",
                "max_rows": 1000,
            }
        )
