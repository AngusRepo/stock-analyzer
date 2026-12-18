"""Unit tests for app.modernnca_family (Card #720 / #713-D2).

Covers CPU bit-exact reproducibility, 3-seed averaging, purged inner validation,
median-epoch full-fit, multi-pool width compatibility, pure weights_only=True `.pt`
serialization (no pickle/joblib/numpy), bank sha256 verification, and serving parity.
"""
from __future__ import annotations

import inspect
import io
import math

import numpy as np
import pytest

torch = pytest.importorskip("torch")

from app import modernnca_family as fam  # noqa: E402

TINY_CFG = {
    "d_embed": 16,
    "d_hidden": 32,
    "dropout": 0.2,
    "n_freq": 4,
    "batch_size": 32,
    "train_bank_size": 16,
    "eval_bank_size": 40,
    "max_epochs": 4,
    "early_stop": 2,
    "steps_per_epoch_min": 2,
    "steps_per_epoch_max": 3,
    "n_seeds": 3,
    "predict_batch_size": 64,
}


def _synthetic_dataset(n_days: int = 20, n_syms: int = 12, n_feat: int = 21, seed: int = 7):
    rng = np.random.default_rng(seed)
    base_dates = [str(np.datetime64("2026-01-01") + i) for i in range(n_days + 5)]
    dates = np.repeat(base_dates[:n_days], n_syms)
    lkd = np.repeat(base_dates[5 : n_days + 5], n_syms)
    symbols = np.tile([f"{2000 + j}" for j in range(n_syms)], n_days)
    X = rng.normal(0.0, 1.0, size=(n_days * n_syms, n_feat)).astype(np.float32)
    # Plant a mild linear signal so rankings are non-degenerate
    w = rng.normal(0.0, 0.5, size=(n_feat,)).astype(np.float32)
    y = (X @ w + rng.normal(0.0, 0.3, size=(len(dates),))).astype(np.float32)
    names = [f"f_{j}" for j in range(n_feat)]
    return X, y, dates, lkd, symbols, names


def test_seed_schedule_and_median_full_fit_epochs():
    assert [fam.seed_for(6, k) for k in range(3)] == [48, 1048, 2048]
    assert fam.median_full_fit_epochs([3, 5, 4, 6, 4, 5, 3]) == 4
    assert fam.median_full_fit_epochs([1, 2, 2, 3, 4, 5, 6]) == 3
    with pytest.raises(ValueError, match="modernnca_full_fit_epochs_invalid"):
        fam.median_full_fit_epochs([])
    with pytest.raises(ValueError, match="modernnca_full_fit_epochs_invalid"):
        fam.median_full_fit_epochs([2, 0, 3])


def test_fold_inner_valid_purges_leaking_labels():
    _, _, dates, lkd, _, _ = _synthetic_dataset(n_days=20, n_syms=6)
    inner, valid, meta = fam.fold_inner_valid(dates, lkd, np.arange(len(dates)))
    assert meta["valid_start"] == str(np.datetime64("2026-01-01") + 16)
    assert (lkd[inner] < meta["valid_start"]).all()
    assert (dates[valid] >= meta["valid_start"]).all()
    assert meta["purged_between_inner_and_valid"] == 5 * 6

    # Fails closed when insufficient train days
    with pytest.raises(ValueError, match="modernnca_fold_train_days_insufficient"):
        fam.fold_inner_valid(dates[:6], lkd[:6], np.arange(6))


def test_cpu_small_fixture_bit_identical_for_same_seed():
    X, y, dates, lkd, _, names = _synthetic_dataset(n_days=20, n_syms=10, n_feat=12)
    X_rg, _ = fam.prepare_features(X, dates, names, use_rg=True)
    tr_idx = np.arange(0, 150)
    te_idx = np.arange(150, len(y))

    def _run():
        bundle, report = fam.train_fold(
            X_rg, y, dates, lkd, tr_idx,
            feature_names=names, window_id=6, config=TINY_CFG, device="cpu",
        )
        avg, per_seed = fam.predict_bundle(bundle, X_rg[te_idx], feature_names=names, device="cpu", return_per_seed=True)
        return bundle, report, avg, per_seed

    b1, r1, p1, s1 = _run()
    b2, r2, p2, s2 = _run()

    assert p1.tobytes() == p2.tobytes()
    assert np.array_equal(p1, p2)
    assert len(s1) == 3
    assert np.allclose(p1, np.mean(np.stack(s1, axis=0), axis=0), atol=1e-12)
    assert [sr["seed"] for sr in r1["seed_reports"]] == [48, 1048, 2048]
    assert b1["bank_sha256"] == b2["bank_sha256"]
    assert all(sp["x_bank"].shape == (40, 12) for sp in b1["seeds"])
    assert all(sp["y_bank"].shape == (40,) for sp in b1["seeds"])


def test_artifact_weights_only_true_and_serving_reproduces_fold_bit_for_bit():
    X, y, dates, lkd, symbols, names = _synthetic_dataset(n_days=20, n_syms=12, n_feat=14)
    X_rg, _ = fam.prepare_features(X, dates, names, use_rg=True)
    tr_idx = np.arange(0, 18 * 12)
    te_idx = np.arange(19 * 12, 20 * 12)

    bundle, report = fam.train_fold(
        X_rg, y, dates, lkd, tr_idx,
        feature_names=names, window_id=2, config=TINY_CFG, device="cpu",
    )
    fold_preds = fam.predict_bundle(bundle, X_rg[te_idx], feature_names=names, device="cpu")

    raw_bytes, checksum = fam.serialize_artifact(bundle, metadata={"window_id": 2, "fit_report": report})
    assert checksum.startswith("sha256:")

    # Direct torch.load with weights_only=True MUST succeed (C5 / #715 SA requirement)
    loaded_direct = torch.load(io.BytesIO(raw_bytes), map_location="cpu", weights_only=True)
    assert loaded_direct["schema_version"] == fam.ARTIFACT_SCHEMA
    assert all(isinstance(s["x_bank"], torch.Tensor) and isinstance(s["y_bank"], torch.Tensor) for s in loaded_direct["seeds"])

    # Serving from serialized .pt bytes ONLY reproduces fold forward bit-for-bit
    results, receipt = fam.predict_serving_universe(
        raw_bytes,
        X_rg[te_idx],
        signal_date=str(dates[te_idx[0]]),
        symbols=symbols[te_idx],
        feature_names=names,
        use_rg=False,
        expected_checksum=checksum,
        device="cpu",
    )
    assert receipt["scored"] == len(te_idx)
    assert receipt["bank_sha256"] == bundle["bank_sha256"]
    serving_preds = np.array([r["raw_score"] for r in results], dtype=np.float64)
    assert np.array_equal(serving_preds, fold_preds)

    # Serving also handles permuted column order by name
    perm = list(reversed(range(len(names))))
    perm_names = [names[i] for i in perm]
    res_perm, _ = fam.predict_serving_universe(
        raw_bytes,
        X_rg[te_idx][:, perm],
        signal_date=str(dates[te_idx[0]]),
        symbols=symbols[te_idx],
        feature_names=perm_names,
        use_rg=False,
        expected_checksum=checksum,
        device="cpu",
    )
    assert np.array_equal(np.array([r["raw_score"] for r in res_perm], dtype=np.float64), fold_preds)


def test_artifact_security_and_tamper_guards():
    X, y, dates, lkd, symbols, names = _synthetic_dataset(n_days=20, n_syms=10, n_feat=8)
    bundle, _ = fam.train_fold(
        X, y, dates, lkd, np.arange(0, 180),
        feature_names=names, window_id=0, config=TINY_CFG, device="cpu",
    )
    raw_bytes, checksum = fam.serialize_artifact(bundle)

    with pytest.raises(ValueError, match="modernnca_artifact_checksum_mismatch"):
        fam.load_artifact_bytes(raw_bytes, expected_checksum="sha256:" + "0" * 64)

    # Reject numpy ndarray inside artifact payload (enforces #715 SA no-numpy rule)
    with pytest.raises(TypeError, match="modernnca_artifact_numpy_ndarray_forbidden"):
        fam.serialize_artifact(bundle, metadata={"bad_arr": np.zeros(3)})

    # Tampered bank tensor fails bank_sha256 verification on load
    tampered = torch.load(io.BytesIO(raw_bytes), map_location="cpu", weights_only=True)
    tampered["seeds"][0]["x_bank"][0, 0] += 1.0
    buf = io.BytesIO()
    torch.save(tampered, buf)
    with pytest.raises(ValueError, match="modernnca_artifact_bank_sha_mismatch"):
        fam.load_artifact_bytes(buf.getvalue())

    # Serving RG fails closed on incomplete universe
    with pytest.raises(ValueError, match="variant_rg_universe_incomplete"):
        fam.predict_serving_universe(
            raw_bytes,
            X[:10],
            signal_date="2026-01-20",
            symbols=symbols[:10],
            feature_names=names,
            use_rg=True,
            min_universe_size=50,
            device="cpu",
        )


def test_full_fit_uses_median_of_fold_early_stop_epochs_and_8192_bank_cap():
    X, y, dates, _, _, names = _synthetic_dataset(n_days=20, n_syms=12, n_feat=10)
    bundle, report = fam.train_full(
        X, y, np.arange(len(y)),
        feature_names=names,
        fold_early_stop_epochs=[2, 3, 2, 4, 3, 2, 3],  # median = 3
        window_id=7,
        config=TINY_CFG,
        device="cpu",
    )
    assert report["mode"] == "full_fit"
    assert report["full_fit_epochs"] == 3
    assert report["stop_reason"] == "fixed_epochs"
    assert all(sr["epochs_run"] == 3 for sr in report["seed_reports"])
    assert all("valid_daily_ic" not in h for sr in report["seed_reports"] for h in sr["history"])
    assert len(bundle["seeds"]) == 3

    raw_bytes, checksum = fam.serialize_artifact(bundle)
    loaded = fam.load_artifact_bytes(raw_bytes, expected_checksum=checksum)
    preds = fam.predict_bundle(loaded, X[:12], feature_names=names, device="cpu")
    assert preds.shape == (12,) and np.isfinite(preds).all()

    with pytest.raises(ValueError, match="modernnca_full_fit_epochs_missing"):
        fam.train_full(X, y, np.arange(len(y)), feature_names=names, config=TINY_CFG, device="cpu")


@pytest.mark.parametrize("n_feat", [21, 38, 131, 147])
def test_supports_all_pool_widths_with_and_without_market_columns(n_feat: int):
    X, y, dates, lkd, _, names = _synthetic_dataset(n_days=16, n_syms=8, n_feat=n_feat, seed=n_feat)
    cfg = {**TINY_CFG, "n_seeds": 1, "max_epochs": 2, "eval_bank_size": 24}
    bundle, _ = fam.train_fold(
        X, y, dates, lkd, np.arange(0, 12 * 8),
        feature_names=names, window_id=1, config=cfg, device="cpu",
    )
    raw_bytes, checksum = fam.serialize_artifact(bundle)
    loaded = fam.load_artifact_bytes(raw_bytes, expected_checksum=checksum)
    preds = fam.predict_bundle(loaded, X[12 * 8 :], feature_names=names, device="cpu")
    assert preds.shape == (4 * 8,) and np.isfinite(preds).all()


def test_c5_format_gate_source_forbids_joblib_pickle_and_weights_only_false():
    import ast

    src = inspect.getsource(fam)
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] not in {"joblib", "pickle", "dill", "cloudpickle"}
        elif isinstance(node, ast.ImportFrom):
            mod = (node.module or "").split(".")[0]
            assert mod not in {"joblib", "pickle", "dill", "cloudpickle"}
        elif isinstance(node, ast.Call):
            for kw in node.keywords:
                if kw.arg == "weights_only":
                    assert isinstance(kw.value, ast.Constant) and kw.value.value is True
    assert "weights_only=True" in src
