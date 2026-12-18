"""Unit tests for app.master_family (Card #721 / #713-D3).

Covers CPU reproducibility, official mkt16 gate & fail-closed uncovered date check,
"none" (fixed-1) gate config, 5d and resid3 targets, 3-seed averaging, median-epoch
full-fit, pure weights_only=True `.pt` serialization (no pickle/joblib/numpy),
and 20-session serving feature history reader with `master_feature_history_incomplete`.
"""
from __future__ import annotations

import ast
import hashlib
import inspect
import io
import json

import numpy as np
import pytest

torch = pytest.importorskip("torch")

from app import market_conditioner as mc  # noqa: E402
from app import master_family as fam  # noqa: E402

TINY_CFG = {
    "d_model": 16,
    "nhead": 4,
    "seq_len": 20,
    "dropout": 0.2,
    "max_epochs": 3,
    "early_stop": 2,
    "min_stocks_per_day": 6,
    "n_seeds": 3,
}


def _make_official_blocks(dates_vocab: list[str], *, drop_dates: set[str] | None = None) -> dict:
    """Build valid checksum-sealed market_conditioner blocks covering dates_vocab minus drop_dates."""
    drop = drop_dates or set()
    added, _ = mc.arm_columns("mkt16")
    declared = mc._declared()
    by_block: dict[str, list[str]] = {}
    for col in added:
        by_block.setdefault(declared[col]["block"], []).append(col)

    rng = np.random.default_rng(123)
    blocks: dict[str, dict] = {}
    for block_name, cols in sorted(by_block.items()):
        values = {}
        for d in dates_vocab:
            if d in drop:
                continue
            values[d] = [float(v) for v in rng.normal(0.0, 1.0, size=len(cols)).tolist()]
        blocks[block_name] = {
            "schema_version": mc.BLOCK_SCHEMA,
            "columns": list(cols),
            "values": values,
            "block_sha256": mc._block_sha(cols, values),
        }
    return blocks


def _synthetic_panel_data(n_days: int = 30, n_syms: int = 10, seed: int = 11):
    rng = np.random.default_rng(seed)
    dates_vocab = [str(np.datetime64("2026-01-01") + i) for i in range(n_days)]
    lkd_vocab = [str(np.datetime64("2026-01-01") + i + 5) for i in range(n_days)]
    syms_vocab = [f"{3000 + j}" for j in range(n_syms)]

    row_day_idx = np.repeat(np.arange(n_days, dtype=np.int64), n_syms)
    row_sym_idx = np.tile(np.arange(n_syms, dtype=np.int64), n_days)
    row_dates = np.asarray([dates_vocab[d] for d in row_day_idx])
    row_syms = np.asarray([syms_vocab[s] for s in row_sym_idx])
    label_known = np.asarray([lkd_vocab[d] for d in row_day_idx])
    markets = np.full(len(row_day_idx), "TW", dtype="<U4")

    # Feature matrix containing MASTER_28_CHANNELS + MKT16_BASE_MARKET_COLS + BETA_60
    extra_cols = [c for c in ("us_sentiment_score", "advance_ratio", "BETA_60") if c not in fam.MASTER_28_CHANNELS]
    feature_names = list(fam.MASTER_28_CHANNELS) + extra_cols
    X_raw = rng.normal(0.0, 1.0, size=(len(row_day_idx), len(feature_names))).astype(np.float32)
    # Keep market cols constant within day
    for d in range(n_days):
        m = row_day_idx == d
        X_raw[m, feature_names.index("us_sentiment_score")] = float(d) * 0.05
        X_raw[m, feature_names.index("advance_ratio")] = 0.5 + 0.01 * (d % 5)

    X_28_rg, _ = fam.daily_rg_28(X_raw[:, : fam.N_CHANNELS], row_dates)
    panel = fam.build_panel(X_28_rg, row_day_idx, row_sym_idx, n_days=n_days, n_syms=n_syms)

    # Plant mild signal
    y5 = (0.3 * X_28_rg[:, 0] - 0.2 * X_28_rg[:, 12] + rng.normal(0.0, 0.5, size=len(row_day_idx))).astype(np.float32)
    base_mkt2 = np.column_stack([
        [float(d) * 0.05 for d in range(n_days)],
        [0.5 + 0.01 * (d % 5) for d in range(n_days)],
    ]).astype(np.float32)
    blocks = _make_official_blocks(dates_vocab)
    mkt16_by_day, mkt16_names, _ = fam.extract_mkt16_by_day(dates_vocab, base_mkt2_by_day=base_mkt2, blocks=blocks)
    return {
        "dates_vocab": dates_vocab,
        "syms_vocab": syms_vocab,
        "row_day_idx": row_day_idx,
        "row_sym_idx": row_sym_idx,
        "row_dates": row_dates,
        "row_syms": row_syms,
        "label_known": label_known,
        "markets": markets,
        "feature_names": feature_names,
        "X_raw": X_raw,
        "panel": panel,
        "y5": y5,
        "base_mkt2": base_mkt2,
        "blocks": blocks,
        "mkt16_by_day": mkt16_by_day,
        "mkt16_names": mkt16_names,
    }


def test_seed_schedule_and_median_full_fit_epochs():
    assert [fam.seed_for(6, k) for k in range(3)] == [48, 1048, 2048]
    assert fam.median_full_fit_epochs([4, 6, 5, 7, 5, 6, 4]) == 5
    with pytest.raises(ValueError, match="master_full_fit_epochs_invalid"):
        fam.median_full_fit_epochs([])
    with pytest.raises(ValueError, match="master_full_fit_epochs_invalid"):
        fam.median_full_fit_epochs([3, 0, 4])


def test_mkt16_extraction_uses_official_conditioner_and_fails_closed_on_uncovered_date():
    data = _synthetic_panel_data(n_days=25, n_syms=8)
    assert data["mkt16_by_day"].shape == (25, 16)
    assert len(data["mkt16_names"]) == 16
    assert data["mkt16_names"][:2] == ["us_sentiment_score", "advance_ratio"]

    # Missing a single date fails closed
    bad_blocks = _make_official_blocks(data["dates_vocab"], drop_dates={data["dates_vocab"][10]})
    with pytest.raises(ValueError, match="master_mkt16_dates_uncovered"):
        fam.extract_mkt16_by_day(data["dates_vocab"], base_mkt2_by_day=data["base_mkt2"], blocks=bad_blocks)

    # Tampered block checksum fails closed
    tampered = _make_official_blocks(data["dates_vocab"])
    first_blk = next(iter(tampered))
    tampered[first_blk]["block_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="master_mkt16_block_checksum_mismatch"):
        fam.extract_mkt16_by_day(data["dates_vocab"], base_mkt2_by_day=data["base_mkt2"], blocks=tampered)

    # All-NaN day in mkt16_by_day passed directly to train_fold fails closed
    bad_mkt = data["mkt16_by_day"].copy()
    bad_mkt[5, :] = np.nan
    tr_idx = np.flatnonzero(data["row_day_idx"] < 22)
    with pytest.raises(ValueError, match="master_mkt16_dates_uncovered"):
        fam.train_fold(
            data["panel"], data["row_day_idx"], data["row_sym_idx"], data["y5"],
            data["dates_vocab"], data["label_known"], tr_idx,
            mkt16_by_day=bad_mkt, window_id=6, config=TINY_CFG, device="cpu",
        )


def test_cpu_fixture_reproducible_and_weights_only_serving_matches_fold_forward():
    data = _synthetic_panel_data(n_days=30, n_syms=10)
    tr_idx = np.flatnonzero(data["row_day_idx"] < 24)
    te_idx = np.flatnonzero(data["row_day_idx"] == 29)  # final session (full 20-day window)

    def _run():
        bundle, report = fam.train_fold(
            data["panel"], data["row_day_idx"], data["row_sym_idx"], data["y5"],
            data["dates_vocab"], data["label_known"], tr_idx,
            mkt16_by_day=data["mkt16_by_day"], window_id=6, config=TINY_CFG, device="cpu",
        )
        idx_out, preds = fam.predict_panel_days(
            bundle, data["panel"], data["row_day_idx"], data["row_sym_idx"], te_idx,
            dates_vocab=data["dates_vocab"], mkt16_by_day=data["mkt16_by_day"], device="cpu",
        )
        return bundle, report, idx_out, preds

    b1, r1, i1, p1 = _run()
    b2, r2, i2, p2 = _run()

    assert np.array_equal(i1, i2)
    assert p1.tobytes() == p2.tobytes()
    assert np.array_equal(p1, p2)
    assert [sr["seed"] for sr in r1["seed_reports"]] == [48, 1048, 2048]

    # Serialize as pure weights_only=True .pt
    raw_bytes, checksum = fam.serialize_artifact(b1, metadata={"window_id": 6, "fit_report": r1})
    loaded_direct = torch.load(io.BytesIO(raw_bytes), map_location="cpu", weights_only=True)
    assert loaded_direct["schema_version"] == fam.ARTIFACT_SCHEMA

    # Serving window built from raw historical rows reproduces fold forward bit-for-bit
    sig_day = data["dates_vocab"][29]
    win = fam.build_serving_window_from_rows(
        data["X_raw"],
        data["row_dates"],
        data["row_syms"],
        data["feature_names"],
        signal_date=sig_day,
        target_symbols=data["syms_vocab"],
        seq_len=fam.SEQ_LEN,
        min_universe_size=8,
    )
    results, receipt = fam.predict_serving_universe(
        raw_bytes,
        win,
        blocks=data["blocks"],
        expected_checksum=checksum,
        device="cpu",
    )
    assert receipt["scored"] == len(data["syms_vocab"])
    serving_preds = np.array([r["raw_score"] for r in results], dtype=np.float64)
    # Match order by symbol (te_idx is already ordered by syms_vocab)
    assert np.allclose(serving_preds, p1, atol=1e-6)


def test_no_gate_config_and_resid3_target_and_full_fit_median_epochs():
    data = _synthetic_panel_data(n_days=28, n_syms=10, seed=99)
    y_resid3 = fam.compute_target(
        data["y5"], data["row_dates"], data["markets"],
        target="resid3", X_base=data["X_raw"], feature_names=data["feature_names"],
    )
    assert y_resid3.shape == data["y5"].shape and np.isfinite(y_resid3).all()

    cfg_none = {**TINY_CFG, "gate_mode": "none", "target": "resid3", "n_seeds": 2}
    tr_idx = np.flatnonzero(data["row_day_idx"] < 24)
    te_idx = np.flatnonzero(data["row_day_idx"] >= 24)

    bundle, report = fam.train_fold(
        data["panel"], data["row_day_idx"], data["row_sym_idx"], y_resid3,
        data["dates_vocab"], data["label_known"], tr_idx,
        mkt16_by_day=None, window_id=3, config=cfg_none, device="cpu",
    )
    assert bundle["gate_mode"] == "none"
    assert bundle["target"] == "resid3"
    assert bundle["mkt_scaler"] is None
    assert all("market_gate.0.weight" not in s["state_dict"] for s in bundle["seeds"])

    _, preds = fam.predict_panel_days(
        bundle, data["panel"], data["row_day_idx"], data["row_sym_idx"], te_idx,
        dates_vocab=data["dates_vocab"], mkt16_by_day=None, device="cpu",
    )
    assert preds.shape == (len(te_idx),) and np.isfinite(preds).all()

    # Full-fit with median of 7-fold early-stop epochs
    ff_bundle, ff_report = fam.train_full(
        data["panel"], data["row_day_idx"], data["row_sym_idx"], y_resid3,
        data["dates_vocab"], tr_idx,
        mkt16_by_day=None,
        fold_early_stop_epochs=[2, 3, 2, 4, 3, 2, 3],
        window_id=7,
        config=cfg_none,
        device="cpu",
    )
    assert ff_report["full_fit_epochs"] == 3
    assert ff_report["stop_reason"] == "fixed_epochs"
    assert all(sr["epochs_run"] == 3 for sr in ff_report["seed_reports"])

    raw_bytes, checksum = fam.serialize_artifact(ff_bundle)
    loaded = fam.load_artifact_bytes(raw_bytes, expected_checksum=checksum)
    assert loaded["gate_mode"] == "none" and loaded["target"] == "resid3"


def test_serving_feature_history_reader_fails_closed_when_incomplete():
    data = _synthetic_panel_data(n_days=25, n_syms=10)
    sig_day = data["dates_vocab"][15]  # only 16 sessions <= sig_day (< 20!)

    # Case 1: Fewer than 20 sessions
    with pytest.raises(ValueError, match="master_feature_history_incomplete:sessions=16<20"):
        fam.build_serving_window_from_rows(
            data["X_raw"], data["row_dates"], data["row_syms"], data["feature_names"],
            signal_date=sig_day, seq_len=20,
        )

    # Case 2: Signal date absent
    with pytest.raises(ValueError, match="master_feature_history_incomplete:signal_date_missing"):
        fam.build_serving_window_from_rows(
            data["X_raw"], data["row_dates"], data["row_syms"], data["feature_names"],
            signal_date="2027-01-01", seq_len=20,
        )

    # Case 3: Required channel missing
    with pytest.raises(ValueError, match="master_feature_history_incomplete:channels_missing"):
        fam.build_serving_window_from_rows(
            data["X_raw"][:, 1:], data["row_dates"], data["row_syms"], data["feature_names"][1:],
            signal_date=data["dates_vocab"][-1], seq_len=20,
        )

    # Case 4: Session universe below min_universe_size
    with pytest.raises(ValueError, match="master_feature_history_incomplete:session_rows"):
        fam.build_serving_window_from_rows(
            data["X_raw"], data["row_dates"], data["row_syms"], data["feature_names"],
            signal_date=data["dates_vocab"][-1], seq_len=20, min_universe_size=50,
        )

    # Case 5: Requested symbol absent on signal_date
    with pytest.raises(ValueError, match="master_feature_history_incomplete:signal_symbols_missing"):
        fam.build_serving_window_from_rows(
            data["X_raw"], data["row_dates"], data["row_syms"], data["feature_names"],
            signal_date=data["dates_vocab"][-1], target_symbols=["3000", "9999"], seq_len=20,
        )


def test_gcs_serving_feature_history_reader_with_mock_bucket():
    """Verify read_serving_feature_history reads sealed oof_forward_prep_v2 shards and verifies SHA256."""
    from app.formal_feature_contract import FEATURE131_SEMANTIC, FEATURES131

    n_days, n_syms = 22, 8
    rng = np.random.default_rng(7)
    dates_vocab = [str(np.datetime64("2026-02-01") + i) for i in range(n_days)]
    syms_vocab = [f"{4000 + j}" for j in range(n_syms)]
    row_dates = np.repeat(dates_vocab, n_syms)
    row_syms = np.tile(syms_vocab, n_days)
    X131 = rng.normal(0.0, 1.0, size=(len(row_dates), len(FEATURES131))).astype(np.float32)

    prefix = "universal/oof_forward_prep_v2/2026-02-22"
    names_bytes = json.dumps(list(FEATURES131)).encode("utf-8")
    buf = io.BytesIO()
    np.savez_compressed(buf, X=X131, dates=row_dates, symbols=row_syms)
    shard_bytes = buf.getvalue()

    names_path = f"{prefix}/prep/feature_names.json"
    shard_path = f"{prefix}/prep/batch_0.npz"
    receipt = {
        "schema_version": "timexer-feature-receipt-v1",
        "business_date": dates_vocab[-1],
        "output_gcs_prefix": prefix,
        "status": "ready",
        "training_dispatched": False,
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
        "batch_count": 1,
        "feature_names_path": names_path,
        "output_checksums": {
            names_path: hashlib.sha256(names_bytes).hexdigest(),
            shard_path: hashlib.sha256(shard_bytes).hexdigest(),
        },
        "price_capture": {"capture_id": "p1"},
        "institutional_capture": {"capture_id": "i1"},
        "global_capture": {"capture_id": "g1"},
    }
    receipt_checksum = hashlib.sha256(json.dumps(receipt, sort_keys=True).encode("utf-8")).hexdigest()
    receipt["receipt_checksum"] = receipt_checksum
    receipt_bytes = json.dumps(receipt).encode("utf-8")

    blobs = {
        f"{prefix}/prep/immutable_receipt.json": receipt_bytes,
        names_path: names_bytes,
        shard_path: shard_bytes,
    }

    class _Blob:
        def __init__(self, payload: bytes):
            self._payload = payload

        def download_as_bytes(self) -> bytes:
            return self._payload

    class _Bucket:
        def blob(self, path: str):
            return _Blob(blobs[path])

    source = {
        "schema_version": "timexer-feature-source-v1",
        "signal_date": dates_vocab[-1],
        "status": "ready",
        "training_dispatched": False,
        "source_gcs_prefix": prefix,
        "source_receipt_checksum": receipt_checksum,
        "feature_semantic_version": FEATURE131_SEMANTIC,
    }
    win = fam.read_serving_feature_history(_Bucket(), source, signal_date=dates_vocab[-1], seq_len=20)
    assert win["x_seq"].shape == (n_syms, 20, 28)
    assert win["receipt"]["sessions"] == 20
    assert win["receipt_checksum"] == receipt_checksum
    assert set(win["market_capture"]) == {"price_capture", "institutional_capture", "global_capture"}


def test_c5_format_gate_source_forbids_joblib_pickle_and_weights_only_false():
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
    assert len(fam.SERVING_GCS_READ_PATHS) >= 5
