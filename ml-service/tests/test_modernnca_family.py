"""Unit tests for app.modernnca_family (Card #720 / #713-D2).

Covers R0 prereg hyperparam lock, CPU bit-exact reproducibility, 3-seed averaging,
inner-only scaler fit, 50/50 full+recent bank sampling, purged inner validation,
median-epoch full-fit, multi-pool widths, pure weights_only=True `.pt` serialization,
recorded transform_config enforcement, mandatory serving universe guard, and C5 gate.
"""
from __future__ import annotations

import ast
import inspect
import io

import numpy as np
import pytest

torch = pytest.importorskip("torch")

from app import modernnca_family as fam  # noqa: E402
from app import variant_transforms as vt  # noqa: E402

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
    w = rng.normal(0.0, 0.5, size=(n_feat,)).astype(np.float32)
    y = (X @ w + rng.normal(0.0, 0.3, size=(len(dates),))).astype(np.float32)
    names = [f"f_{j}" for j in range(n_feat)]
    return X, y, dates, lkd, symbols, names


def test_default_config_locked_to_r0_prereg_matrix():
    """Pins DEFAULT_CONFIG to registrations/r33_decouple_713_r0_matrix.json hyperparams.ModernNCA."""
    assert fam.DEFAULT_CONFIG["d_embed"] == 128
    assert fam.DEFAULT_CONFIG["d_hidden"] == 256
    assert fam.DEFAULT_CONFIG["dropout"] == pytest.approx(0.2)
    assert fam.DEFAULT_CONFIG["use_plr"] is True
    assert fam.DEFAULT_CONFIG["n_freq"] == 8
    assert fam.DEFAULT_CONFIG["plr_sigma"] == pytest.approx(0.2)
    assert fam.DEFAULT_CONFIG["lr"] == pytest.approx(1.5e-3)
    assert fam.DEFAULT_CONFIG["weight_decay"] == pytest.approx(1e-4)
    assert fam.DEFAULT_CONFIG["batch_size"] == 2048
    assert fam.DEFAULT_CONFIG["train_bank_size"] == 1024
    assert fam.DEFAULT_CONFIG["eval_bank_size"] == 8192
    assert fam.DEFAULT_CONFIG["max_epochs"] == 12
    assert fam.DEFAULT_CONFIG["early_stop"] == 4
    assert fam.DEFAULT_CONFIG["n_seeds"] == 3
    assert fam.DEFAULT_CONFIG["inner_valid_fraction"] == pytest.approx(0.2)
    assert fam.DEFAULT_CONFIG["use_bf16"] is False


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
    with pytest.raises(ValueError, match="modernnca_fold_train_days_insufficient"):
        fam.fold_inner_valid(dates[:6], lkd[:6], np.arange(6))


def test_fold_scaler_is_fit_strictly_on_inner_rows_not_valid():
    """Kills mutation N4 (fitting scaler on all train rows including inner validation)."""
    X, y, dates, lkd, _, names = _synthetic_dataset(n_days=20, n_syms=10, n_feat=8, seed=19)
    tr_idx = np.arange(0, 200)
    inner, valid, _ = fam.fold_inner_valid(dates, lkd, tr_idx)

    # Inject huge positive shift ONLY into validation rows so full-train scaler diverges sharply
    X_shifted = X.copy()
    X_shifted[valid, :] += 500.0

    bundle, _ = fam.train_fold(
        X_shifted, y, dates, lkd, tr_idx,
        feature_names=names,
        transform_config=fam.build_transform_config(use_rg=False),
        window_id=0,
        config={**TINY_CFG, "n_seeds": 1, "max_epochs": 2},
        device="cpu",
    )
    expected_inner = fam.fit_scaler(X_shifted[inner], clip=fam.DEFAULT_CONFIG["scaler_clip"])
    wrong_all = fam.fit_scaler(X_shifted[tr_idx], clip=fam.DEFAULT_CONFIG["scaler_clip"])
    assert np.allclose(bundle["scaler"]["median"], expected_inner["median"], atol=1e-6)
    assert np.allclose(bundle["scaler"]["scale"], expected_inner["scale"], atol=1e-6)
    assert not np.allclose(bundle["scaler"]["scale"], wrong_all["scale"], atol=1e-2)


def test_inference_bank_sampling_uses_50_percent_full_and_50_percent_recent_half():
    """Kills mutation N11 (uniform bank sampling without 50% recent-half weighting)."""
    rng = np.random.default_rng(42)
    n_all = 10_000
    eval_bank = 2_000
    idx = fam._sample_inference_bank_indices(rng, n_all, eval_bank)
    assert len(idx) == eval_bank
    # First half drawn from [0, n_all), second half exclusively from [n_all // 2, n_all)
    recent_cut = int(n_all * 0.5)
    assert (idx[eval_bank // 2 :] >= recent_cut).all()
    recent_frac = float(np.mean(idx >= recent_cut))
    assert recent_frac > 0.70  # theoretical ~0.75 vs uniform ~0.50


def test_cpu_small_fixture_bit_identical_for_same_seed():
    X, y, dates, lkd, _, names = _synthetic_dataset(n_days=20, n_syms=10, n_feat=12)
    X_rg, prep_rec = fam.prepare_features(X, dates, names, use_rg=True, pool_name="chipfund21", market_arm="mkt16")
    tr_idx = np.arange(0, 150)
    te_idx = np.arange(150, len(y))

    def _run():
        bundle, report = fam.train_fold(
            X_rg, y, dates, lkd, tr_idx,
            feature_names=names,
            transform_config=prep_rec["transform_config"],
            window_id=6,
            config=TINY_CFG,
            device="cpu",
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
    assert b1["transform_config"]["use_rg"] is True
    assert b1["transform_config"]["pool_contract_sha256"] == vt.load_pool_contract()["contract_sha256"]
    assert all(sp["x_bank"].shape == (40, 12) for sp in b1["seeds"])
    assert all(sp["y_bank"].shape == (40,) for sp in b1["seeds"])


def test_artifact_weights_only_true_and_serving_reproduces_fold_bit_for_bit():
    X, y, dates, lkd, symbols, names = _synthetic_dataset(n_days=20, n_syms=12, n_feat=14)
    X_rg, prep_rec = fam.prepare_features(X, dates, names, use_rg=True)
    tr_idx = np.arange(0, 18 * 12)
    te_idx = np.arange(19 * 12, 20 * 12)

    bundle, report = fam.train_fold(
        X_rg, y, dates, lkd, tr_idx,
        feature_names=names,
        transform_config=prep_rec["transform_config"],
        window_id=2,
        config=TINY_CFG,
        device="cpu",
    )
    fold_preds = fam.predict_bundle(bundle, X_rg[te_idx], feature_names=names, device="cpu")

    raw_bytes, checksum = fam.serialize_artifact(bundle, metadata={"window_id": 2, "fit_report": report})
    assert checksum.startswith("sha256:")

    loaded_direct = torch.load(io.BytesIO(raw_bytes), map_location="cpu", weights_only=True)
    assert loaded_direct["schema_version"] == fam.ARTIFACT_SCHEMA
    assert loaded_direct["transform_config"]["use_rg"] is True
    assert all(isinstance(s["x_bank"], torch.Tensor) and isinstance(s["y_bank"], torch.Tensor) for s in loaded_direct["seeds"])

    # Serving from raw day matrix + .pt artifact ONLY runs RG per recorded transform_config
    # and matches fold forward bit-for-bit!
    results, receipt = fam.predict_serving_universe(
        raw_bytes,
        X[te_idx],
        signal_date=str(dates[te_idx[0]]),
        symbols=symbols[te_idx],
        feature_names=names,
        min_universe_size=len(te_idx),
        expected_checksum=checksum,
        device="cpu",
    )
    assert receipt["scored"] == len(te_idx)
    assert receipt["bank_sha256"] == bundle["bank_sha256"]
    assert receipt["transform_config"]["use_rg"] is True
    serving_preds = np.array([r["raw_score"] for r in results], dtype=np.float64)
    assert np.array_equal(serving_preds, fold_preds)

    # Permuted feature column order also reproduces fold forward bit-for-bit
    perm = list(reversed(range(len(names))))
    perm_names = [names[i] for i in perm]
    res_perm, _ = fam.predict_serving_universe(
        raw_bytes,
        X[te_idx][:, perm],
        signal_date=str(dates[te_idx[0]]),
        symbols=symbols[te_idx],
        feature_names=perm_names,
        min_universe_size=len(te_idx),
        expected_checksum=checksum,
        device="cpu",
    )
    assert np.array_equal(np.array([r["raw_score"] for r in res_perm], dtype=np.float64), fold_preds)


def test_serving_enforces_recorded_transform_config_and_mandatory_universe_guard():
    X, y, dates, lkd, symbols, names = _synthetic_dataset(n_days=20, n_syms=10, n_feat=8)
    tr_idx = np.arange(0, 180)
    te_idx = np.arange(190, 200)

    # 1. Artifact trained RAW (use_rg=False)
    raw_tcfg = fam.build_transform_config(use_rg=False, pool_name="chipfund21", market_arm="mkt16")
    b_raw, _ = fam.train_fold(
        X, y, dates, lkd, tr_idx,
        feature_names=names, transform_config=raw_tcfg, window_id=0, config={**TINY_CFG, "n_seeds": 1}, device="cpu",
    )
    pt_raw, chk_raw = fam.serialize_artifact(b_raw)

    # Calling serving with use_rg=True against a RAW-trained artifact MUST raise!
    with pytest.raises(ValueError, match="modernnca_serving_transform_mismatch:use_rg"):
        fam.predict_serving_universe(
            pt_raw, X[te_idx], signal_date=str(dates[te_idx[0]]), symbols=symbols[te_idx],
            feature_names=names, use_rg=True, min_universe_size=10, expected_checksum=chk_raw, device="cpu",
        )

    # Calling with use_rg=None follows artifact's recorded use_rg=False cleanly
    res_raw, rec_raw = fam.predict_serving_universe(
        pt_raw, X[te_idx], signal_date=str(dates[te_idx[0]]), symbols=symbols[te_idx],
        feature_names=names, expected_checksum=chk_raw, device="cpu",
    )
    assert rec_raw["transform_config"]["use_rg"] is False
    assert np.array_equal(
        np.array([r["raw_score"] for r in res_raw], dtype=np.float64),
        fam.predict_bundle(b_raw, X[te_idx], feature_names=names, device="cpu"),
    )

    # 2. Artifact trained RG (use_rg=True)
    X_rg, prep_rec = fam.prepare_features(X, dates, names, use_rg=True)
    b_rg, _ = fam.train_fold(
        X_rg, y, dates, lkd, tr_idx,
        feature_names=names, transform_config=prep_rec["transform_config"], window_id=0, config={**TINY_CFG, "n_seeds": 1}, device="cpu",
    )
    pt_rg, chk_rg = fam.serialize_artifact(b_rg)

    # Calling serving with use_rg=False against an RG-trained artifact MUST raise!
    with pytest.raises(ValueError, match="modernnca_serving_transform_mismatch:use_rg"):
        fam.predict_serving_universe(
            pt_rg, X[te_idx], signal_date=str(dates[te_idx[0]]), symbols=symbols[te_idx],
            feature_names=names, use_rg=False, expected_checksum=chk_rg, device="cpu",
        )

    # Calling serving on an RG artifact WITHOUT min_universe_size / expected_universe_symbols MUST fail closed!
    with pytest.raises(ValueError, match="variant_rg_universe_incomplete:min_universe_size_required"):
        fam.predict_serving_universe(
            pt_rg, X[te_idx], signal_date=str(dates[te_idx[0]]), symbols=symbols[te_idx],
            feature_names=names, expected_checksum=chk_rg, device="cpu",
        )

    # Calling with insufficient rows vs min_universe_size MUST fail closed!
    with pytest.raises(ValueError, match="variant_rg_universe_incomplete"):
        fam.predict_serving_universe(
            pt_rg, X[te_idx], signal_date=str(dates[te_idx[0]]), symbols=symbols[te_idx],
            feature_names=names, min_universe_size=50, expected_checksum=chk_rg, device="cpu",
        )


def test_artifact_security_and_tamper_guards():
    X, y, dates, lkd, _, names = _synthetic_dataset(n_days=20, n_syms=10, n_feat=8)
    bundle, _ = fam.train_fold(
        X, y, dates, lkd, np.arange(0, 180),
        feature_names=names, window_id=0, config={**TINY_CFG, "n_seeds": 1}, device="cpu",
    )
    raw_bytes, _ = fam.serialize_artifact(bundle)

    with pytest.raises(ValueError, match="modernnca_artifact_checksum_mismatch"):
        fam.load_artifact_bytes(raw_bytes, expected_checksum="sha256:" + "0" * 64)

    with pytest.raises(TypeError, match="modernnca_artifact_numpy_ndarray_forbidden"):
        fam.serialize_artifact(bundle, metadata={"bad_arr": np.zeros(3)})

    tampered = torch.load(io.BytesIO(raw_bytes), map_location="cpu", weights_only=True)
    tampered["seeds"][0]["x_bank"][0, 0] += 1.0
    buf = io.BytesIO()
    torch.save(tampered, buf)
    with pytest.raises(ValueError, match="modernnca_artifact_bank_sha_mismatch"):
        fam.load_artifact_bytes(buf.getvalue())

    # Kills mutation R3: artifact missing transform_config MUST fail closed on load and serving
    missing_tcfg = torch.load(io.BytesIO(raw_bytes), map_location="cpu", weights_only=True)
    del missing_tcfg["transform_config"]
    buf_missing = io.BytesIO()
    torch.save(missing_tcfg, buf_missing)
    with pytest.raises(ValueError, match="modernnca_artifact_transform_config_missing"):
        fam.load_artifact_bytes(buf_missing.getvalue())

    with pytest.raises(ValueError, match="modernnca_artifact_transform_config_missing"):
        fam._normalize_transform_config(None)

    # Kills mutation R3c: non-bool use_rg (e.g. string "false") MUST raise in _normalize_transform_config & serving
    with pytest.raises(ValueError, match="modernnca_transform_config_invalid"):
        fam._normalize_transform_config({"use_rg": "false"})
    bundle_str_rg = {**bundle, "transform_config": {**bundle["transform_config"], "use_rg": "false"}}
    with pytest.raises(ValueError, match="modernnca_transform_config_invalid"):
        fam.predict_serving_universe(
            bundle_str_rg,
            X[:10],
            signal_date=str(dates[0]),
            symbols=[f"{2000 + i}" for i in range(10)],
            feature_names=names,
            min_universe_size=10,
            device="cpu",
        )

    bundle_no_tcfg = {k: v for k, v in bundle.items() if k != "transform_config"}
    with pytest.raises(ValueError, match="modernnca_artifact_transform_config_missing"):
        fam.serialize_artifact(bundle_no_tcfg)
    with pytest.raises(ValueError, match="modernnca_artifact_transform_config_missing"):
        fam.predict_serving_universe(
            bundle_no_tcfg,
            X[:10],
            signal_date=str(dates[0]),
            symbols=[f"{2000 + i}" for i in range(10)],
            feature_names=names,
            min_universe_size=10,
            device="cpu",
        )


def test_full_fit_uses_median_of_fold_early_stop_epochs_and_8192_bank_cap():
    X, y, _, _, _, names = _synthetic_dataset(n_days=20, n_syms=12, n_feat=10)
    bundle, report = fam.train_full(
        X, y, np.arange(len(y)),
        feature_names=names,
        transform_config=fam.build_transform_config(use_rg=True, pool_name="chipfund21", market_arm="mkt16"),
        fold_early_stop_epochs=[2, 3, 2, 4, 3, 2, 3],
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


def test_c5_format_gate_and_single_owner_rg_source_check():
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
    assert "_fallback_daily_rank_gauss" not in src
    assert "from .variant_transforms import daily_rank_gauss" in src
