"""Unit tests for app.master_family (Card #721 / #713-D3).

Covers R0 prereg hyperparam lock, 2*sigmoid gate centering, D1 single-owner channels & RG &
resid3_targets (with keep-mask enforcement), CPU reproducibility, official mkt16 gate &
fail-closed uncovered date check, "none" gate, 3-seed averaging, median-epoch full-fit,
pure weights_only=True `.pt` serialization, mandatory serving universe guard & duplicate
check, and C5 format gate.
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
from app import variant_transforms as vt  # noqa: E402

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


def _synthetic_panel_data(n_days: int = 30, n_syms: int = 12, seed: int = 11):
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

    channels = fam.master_channels()
    extra_cols = [c for c in ("us_sentiment_score", "advance_ratio", "BETA_60") if c not in channels]
    feature_names = list(channels) + extra_cols
    X_raw = rng.normal(0.0, 1.0, size=(len(row_day_idx), len(feature_names))).astype(np.float32)
    for d in range(n_days):
        m = row_day_idx == d
        X_raw[m, feature_names.index("us_sentiment_score")] = float(d) * 0.05
        X_raw[m, feature_names.index("advance_ratio")] = 0.5 + 0.01 * (d % 5)

    X_28_rg, _ = fam.daily_rg_28(X_raw[:, : fam.N_CHANNELS], row_dates)
    panel = fam.build_panel(X_28_rg, row_day_idx, row_sym_idx, n_days=n_days, n_syms=n_syms)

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


def test_default_config_and_channels_locked_to_r0_matrix_and_d1_contract():
    """Pins DEFAULT_CONFIG to R0 matrix (kills S9/S10/S11) and channels to D1 contract order."""
    assert fam.DEFAULT_CONFIG["c_in"] == 28
    assert fam.DEFAULT_CONFIG["m_dim"] == 16
    assert fam.DEFAULT_CONFIG["d_model"] == 64
    assert fam.DEFAULT_CONFIG["nhead"] == 4
    assert fam.DEFAULT_CONFIG["seq_len"] == 20
    assert fam.DEFAULT_CONFIG["dropout"] == pytest.approx(0.2)
    assert fam.DEFAULT_CONFIG["lr"] == pytest.approx(4e-4)
    assert fam.DEFAULT_CONFIG["weight_decay"] == pytest.approx(1e-4)
    assert fam.DEFAULT_CONFIG["mse_weight"] == pytest.approx(0.25)
    assert fam.DEFAULT_CONFIG["max_epochs"] == 25
    assert fam.DEFAULT_CONFIG["early_stop"] == 5
    assert fam.DEFAULT_CONFIG["n_seeds"] == 3
    assert fam.DEFAULT_CONFIG["inner_valid_fraction"] == pytest.approx(0.2)

    contract_cols = vt.load_pool_contract()["family_candidates"]["MASTER"]["channels"]["columns"]
    assert list(fam.master_channels()) == list(contract_cols)
    assert list(fam.MASTER_28_CHANNELS) == list(contract_cols)
    assert contract_cols[0] == "institutional_net"
    assert contract_cols[12] == "return_3d"
    assert contract_cols[-1] == "vol_share_turnover_21d"


def test_market_gate_centered_at_one_with_two_times_sigmoid():
    """Kills mutation S12 (removing 2.0 centering factor on sigmoid market gate)."""
    torch.manual_seed(0)
    m_gated = fam.build_model({**TINY_CFG, "gate_mode": "mkt16", "dropout": 0.0})
    m_none = fam.build_model({**TINY_CFG, "gate_mode": "none", "dropout": 0.0})
    # Copy shared weights identically and zero out market_gate so sigmoid(0) = 0.5 -> 2 * 0.5 = 1.0
    shared = {k: v.clone() for k, v in m_none.state_dict().items()}
    m_gated.load_state_dict(shared, strict=False)
    for p in m_gated.market_gate.parameters():
        torch.nn.init.zeros_(p)
    m_gated.eval()
    m_none.eval()
    x = torch.randn(8, 20, 28)
    m_zero = torch.zeros(16)
    with torch.no_grad():
        out_gated = m_gated(x, m_zero)
        out_none = m_none(x, None)
    assert torch.allclose(out_gated, out_none, atol=1e-6)


def test_seed_schedule_and_median_full_fit_epochs():
    assert [fam.seed_for(6, k) for k in range(3)] == [48, 1048, 2048]
    assert fam.median_full_fit_epochs([4, 6, 5, 7, 5, 6, 4]) == 5
    with pytest.raises(ValueError, match="master_full_fit_epochs_invalid"):
        fam.median_full_fit_epochs([])
    with pytest.raises(ValueError, match="master_full_fit_epochs_invalid"):
        fam.median_full_fit_epochs([3, 0, 4])


def test_mkt16_extraction_uses_official_conditioner_and_fails_closed_on_uncovered_date():
    data = _synthetic_panel_data(n_days=25, n_syms=10)
    assert data["mkt16_by_day"].shape == (25, 16)
    assert len(data["mkt16_names"]) == 16
    assert data["mkt16_names"][:2] == ["us_sentiment_score", "advance_ratio"]

    bad_blocks = _make_official_blocks(data["dates_vocab"], drop_dates={data["dates_vocab"][10]})
    with pytest.raises(ValueError, match="master_mkt16_dates_uncovered"):
        fam.extract_mkt16_by_day(data["dates_vocab"], base_mkt2_by_day=data["base_mkt2"], blocks=bad_blocks)

    tampered = _make_official_blocks(data["dates_vocab"])
    first_blk = next(iter(tampered))
    tampered[first_blk]["block_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="master_mkt16_block_checksum_mismatch"):
        fam.extract_mkt16_by_day(data["dates_vocab"], base_mkt2_by_day=data["base_mkt2"], blocks=tampered)

    bad_mkt = data["mkt16_by_day"].copy()
    bad_mkt[5, :] = np.nan
    tr_idx = np.flatnonzero(data["row_day_idx"] < 22)
    with pytest.raises(ValueError, match="master_mkt16_dates_uncovered"):
        fam.train_fold(
            data["panel"], data["row_day_idx"], data["row_sym_idx"], data["y5"],
            data["dates_vocab"], data["label_known"], tr_idx,
            mkt16_by_day=bad_mkt, window_id=6, config=TINY_CFG, device="cpu",
        )


def test_cpu_fixture_reproducible_three_seed_average_and_weights_only_serving():
    """Verifies determinism, exact 3-seed averaging (kills S8), and weights_only=True serving parity."""
    data = _synthetic_panel_data(n_days=30, n_syms=12)
    tr_idx = np.flatnonzero(data["row_day_idx"] < 24)
    te_idx = np.flatnonzero(data["row_day_idx"] == 29)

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
    b2, _, i2, p2 = _run()

    assert np.array_equal(i1, i2)
    assert p1.tobytes() == p2.tobytes()
    assert np.array_equal(p1, p2)
    assert [sr["seed"] for sr in r1["seed_reports"]] == [48, 1048, 2048]

    raw_bytes, checksum = fam.serialize_artifact(b1, metadata={"window_id": 6, "fit_report": r1})
    loaded_direct = torch.load(io.BytesIO(raw_bytes), map_location="cpu", weights_only=True)
    assert loaded_direct["schema_version"] == fam.ARTIFACT_SCHEMA

    sig_day = data["dates_vocab"][29]
    win = fam.build_serving_window_from_rows(
        data["X_raw"],
        data["row_dates"],
        data["row_syms"],
        data["feature_names"],
        signal_date=sig_day,
        target_symbols=data["syms_vocab"],
        seq_len=fam.SEQ_LEN,
        min_universe_size=10,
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
    assert np.allclose(serving_preds, p1, atol=1e-6)

    # Explicit 3-seed mean check (kills mutation S8 returning only seed 0)
    avg_direct, per_seed = fam.predict_day_windows(
        loaded_direct, win["x_seq"], mkt16_vec=data["mkt16_by_day"][29], device="cpu", return_per_seed=True,
    )
    assert len(per_seed) == 3
    assert not np.allclose(per_seed[0], per_seed[1])
    assert np.allclose(serving_preds, np.mean(np.stack(per_seed, axis=0), axis=0), atol=1e-12)
    assert np.allclose(avg_direct, serving_preds, atol=1e-12)


def test_no_gate_config_d1_resid3_keep_mask_and_full_fit_median_epochs():
    data = _synthetic_panel_data(n_days=28, n_syms=12, seed=99)
    # Remove 7 rows on day 0 so day 0 has only 5 finite rows (< RESID3_MIN_DAY_ROWS=10) -> D1 drops day 0
    day0_rows = np.flatnonzero(data["row_day_idx"] == 0)
    keep_rows = np.ones(len(data["y5"]), dtype=bool)
    keep_rows[day0_rows[5:]] = False

    row_day_idx = data["row_day_idx"][keep_rows]
    row_sym_idx = data["row_sym_idx"][keep_rows]
    row_dates = data["row_dates"][keep_rows]
    markets = data["markets"][keep_rows]
    label_known = data["label_known"][keep_rows]
    X_raw = data["X_raw"][keep_rows]
    y5 = data["y5"][keep_rows]

    y_resid3, keep_mask, rec = fam.compute_target(
        y5, row_dates, markets,
        target="resid3", X_base=X_raw, feature_names=data["feature_names"],
    )
    # Direct parity with D1 resid3_targets
    d1_y, d1_keep, _ = vt.resid3_targets(
        y5, X_raw, row_dates, markets, data["feature_names"]
    )
    sparse_day0 = np.flatnonzero(row_day_idx == 0)
    assert len(sparse_day0) == 5
    assert np.array_equal(keep_mask, d1_keep)
    assert not keep_mask[sparse_day0].any()
    assert np.isnan(y_resid3[sparse_day0]).all()
    assert np.allclose(y_resid3[keep_mask], d1_y.astype(np.float32), atol=1e-6)
    assert rec["rows_dropped"] == 5

    cfg_none = {**TINY_CFG, "gate_mode": "none", "target": "resid3", "n_seeds": 2}
    tr_idx = np.flatnonzero(row_day_idx < 24)
    te_idx = np.flatnonzero(row_day_idx >= 24)

    bundle, _ = fam.train_fold(
        data["panel"], row_day_idx, row_sym_idx, y_resid3,
        data["dates_vocab"], label_known, tr_idx,
        keep_mask=keep_mask, mkt16_by_day=None, window_id=3, config=cfg_none, device="cpu",
    )
    assert bundle["gate_mode"] == "none"
    assert bundle["target"] == "resid3"
    assert bundle["mkt_scaler"] is None
    assert all("market_gate.0.weight" not in s["state_dict"] for s in bundle["seeds"])

    _, preds = fam.predict_panel_days(
        bundle, data["panel"], row_day_idx, row_sym_idx, te_idx,
        dates_vocab=data["dates_vocab"], mkt16_by_day=None, device="cpu",
    )
    assert preds.shape == (len(te_idx),) and np.isfinite(preds).all()

    ff_bundle, ff_report = fam.train_full(
        data["panel"], row_day_idx, row_sym_idx, y_resid3,
        data["dates_vocab"], tr_idx,
        keep_mask=keep_mask, mkt16_by_day=None,
        fold_early_stop_epochs=[2, 3, 2, 4, 3, 2, 3],
        window_id=7, config=cfg_none, device="cpu",
    )
    assert ff_report["full_fit_epochs"] == 3
    assert ff_report["stop_reason"] == "fixed_epochs"
    assert all(sr["epochs_run"] == 3 for sr in ff_report["seed_reports"])

    raw_bytes, checksum = fam.serialize_artifact(ff_bundle)
    loaded = fam.load_artifact_bytes(raw_bytes, expected_checksum=checksum)
    assert loaded["gate_mode"] == "none" and loaded["target"] == "resid3"


def test_serving_feature_history_reader_fails_closed_when_incomplete_or_duplicate():
    data = _synthetic_panel_data(n_days=25, n_syms=10)
    sig_day_short = data["dates_vocab"][15]

    # Case 0: Omitting min_universe_size / expected_universe_symbols MUST fail closed!
    with pytest.raises(ValueError, match="master_feature_history_incomplete:min_universe_size_required"):
        fam.build_serving_window_from_rows(
            data["X_raw"], data["row_dates"], data["row_syms"], data["feature_names"],
            signal_date=data["dates_vocab"][-1], seq_len=20,
        )

    # Case 1: Fewer than 20 sessions
    with pytest.raises(ValueError, match="master_feature_history_incomplete:sessions=16<20"):
        fam.build_serving_window_from_rows(
            data["X_raw"], data["row_dates"], data["row_syms"], data["feature_names"],
            signal_date=sig_day_short, seq_len=20, min_universe_size=8,
        )

    # Case 2: Signal date absent
    with pytest.raises(ValueError, match="master_feature_history_incomplete:signal_date_missing"):
        fam.build_serving_window_from_rows(
            data["X_raw"], data["row_dates"], data["row_syms"], data["feature_names"],
            signal_date="2027-01-01", seq_len=20, min_universe_size=8,
        )

    # Case 3: Required channel missing
    with pytest.raises(ValueError, match="master_feature_history_incomplete:channels_missing"):
        fam.build_serving_window_from_rows(
            data["X_raw"][:, 1:], data["row_dates"], data["row_syms"], data["feature_names"][1:],
            signal_date=data["dates_vocab"][-1], seq_len=20, min_universe_size=8,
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
            signal_date=data["dates_vocab"][-1], target_symbols=["3000", "9999"], seq_len=20, min_universe_size=8,
        )

    # Case 6: Duplicate (date, symbol) row inside the 20-session window (kills mutation S5!)
    dup_X = np.vstack([data["X_raw"], data["X_raw"][-1:]])
    dup_dates = np.concatenate([data["row_dates"], data["row_dates"][-1:]])
    dup_syms = np.concatenate([data["row_syms"], data["row_syms"][-1:]])
    with pytest.raises(ValueError, match="master_feature_history_incomplete:duplicate_row"):
        fam.build_serving_window_from_rows(
            dup_X, dup_dates, dup_syms, data["feature_names"],
            signal_date=data["dates_vocab"][-1], seq_len=20, min_universe_size=8,
        )


_MASTER_POISON_HITS: list[str] = []


def _record_master_poison_hit(tag: str) -> str:
    _MASTER_POISON_HITS.append(tag)
    return tag


class _MasterPoisonPayload:
    def __init__(self, tag: str):
        self.tag = tag

    def __reduce__(self):
        return (_record_master_poison_hit, (self.tag,))


def test_gcs_serving_feature_history_reader_with_mock_bucket():
    from app.formal_feature_contract import FEATURE131_SEMANTIC, FEATURES131

    n_days, n_syms = 22, 8
    rng = np.random.default_rng(7)
    dates_vocab = [str(np.datetime64("2026-02-01") + i) for i in range(n_days)]
    syms_vocab = [f"{4000 + j}" for j in range(n_syms)]
    row_dates = np.repeat(dates_vocab, n_syms)
    row_syms = np.tile(syms_vocab, n_days)
    n_rows = len(row_dates)
    X131 = rng.normal(0.0, 1.0, size=(n_rows, len(FEATURES131))).astype(np.float32)

    # M2: build a full prep_universal_batch-schema shard (including object-str arrays AND
    # non-string object columns series_close / sequence_records written by universal_training.py:965-978).
    prefix = "universal/oof_forward_prep_v2/2026-02-22"
    names_bytes = json.dumps(list(FEATURES131)).encode("utf-8")
    series_close_obj = np.empty(2, dtype=object)
    series_close_obj[0] = [100.0, 101.5, 102.0]
    series_close_obj[1] = [50.0, 49.5, 51.0]
    seq_records_obj = np.empty(2, dtype=object)
    seq_records_obj[0] = {"symbol": "4000", "close": [100.0, 101.5]}
    seq_records_obj[1] = {"symbol": "4001", "close": [50.0, 49.5]}

    def _pack_shard(dates_arr, seq_rec_arr) -> bytes:
        b = io.BytesIO()
        np.savez_compressed(
            b,
            X=X131,
            y=rng.normal(0.0, 0.01, size=n_rows).astype(np.float32),
            target_returns=rng.normal(0.0, 0.01, size=n_rows).astype(np.float64),
            dates=dates_arr,
            symbols=np.asarray(row_syms.tolist(), dtype=object),
            markets=np.asarray(["TWSE"] * n_rows, dtype=object),
            label_known_dates=np.asarray(row_dates.tolist(), dtype=object),
            sectors=np.asarray(["Tech"] * n_rows, dtype=object),
            missingness_rates=np.zeros(len(FEATURES131), dtype=np.float32),
            series_close=series_close_obj,
            sequence_records=seq_rec_arr,
        )
        return b.getvalue()

    names_path = f"{prefix}/prep/feature_names.json"
    shard_path = f"{prefix}/prep/batch_0.npz"

    class _Blob:
        def __init__(self, payload: bytes):
            self._payload = payload

        def download_as_bytes(self) -> bytes:
            return self._payload

    def _make_bucket_and_source(shard_raw: bytes):
        rec = {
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
                shard_path: hashlib.sha256(shard_raw).hexdigest(),
            },
            "price_capture": {"capture_id": "p1"},
            "institutional_capture": {"capture_id": "i1"},
            "global_capture": {"capture_id": "g1"},
        }
        rec_chk = hashlib.sha256(json.dumps(rec, sort_keys=True).encode("utf-8")).hexdigest()
        rec["receipt_checksum"] = rec_chk
        blobs = {
            f"{prefix}/prep/immutable_receipt.json": json.dumps(rec).encode("utf-8"),
            names_path: names_bytes,
            shard_path: shard_raw,
        }

        class _Bucket:
            def blob(self, path: str):
                return _Blob(blobs[path])

        src = {
            "schema_version": "timexer-feature-source-v1",
            "signal_date": dates_vocab[-1],
            "status": "ready",
            "training_dispatched": False,
            "source_gcs_prefix": prefix,
            "source_receipt_checksum": rec_chk,
            "feature_semantic_version": FEATURE131_SEMANTIC,
        }
        return _Bucket(), src, rec_chk

    shard_bytes = _pack_shard(np.asarray(row_dates.tolist(), dtype=object), seq_records_obj)
    bucket, source, receipt_checksum = _make_bucket_and_source(shard_bytes)

    with pytest.raises(ValueError, match="master_feature_history_incomplete:min_universe_size_required"):
        fam.read_serving_feature_history(bucket, source, signal_date=dates_vocab[-1], seq_len=20)

    win = fam.read_serving_feature_history(
        bucket, source, signal_date=dates_vocab[-1], seq_len=20, min_universe_size=n_syms,
    )
    assert win["x_seq"].shape == (n_syms, 20, 28)
    assert win["receipt"]["sessions"] == 20
    assert win["receipt_checksum"] == receipt_checksum
    assert set(win["market_capture"]) == {"price_capture", "institutional_capture", "global_capture"}

    # M2 bit-exact parity: compare against direct build_serving_window_from_rows on the exact same arrays
    idx_map = {n: i for i, n in enumerate(FEATURES131)}
    needed_cols = list(fam.master_channels()) + [c for c in fam.MKT16_BASE_MARKET_COLS if c in idx_map]
    keep_idx = [idx_map[c] for c in needed_cols]
    ref_win = fam.build_serving_window_from_rows(
        X131[:, keep_idx], row_dates, row_syms, needed_cols,
        signal_date=dates_vocab[-1], seq_len=20, min_universe_size=n_syms,
    )
    assert win["symbols"] == ref_win["symbols"]
    assert np.array_equal(win["x_seq"], ref_win["x_seq"])

    # M3 poison test 1 (READ key `dates`): MUST reject with forbidden_global / non_str / npz_object
    # AND NEVER execute `_MasterPoisonPayload.__reduce__` (kills allow_pickle=True mutation!).
    import pickle
    _MASTER_POISON_HITS.clear()
    poison_dates = np.empty(n_rows, dtype=object)
    poison_dates[:] = row_dates.tolist()
    poison_dates[0] = _MasterPoisonPayload("dates_read")
    p_bucket, p_source, _ = _make_bucket_and_source(_pack_shard(poison_dates, seq_records_obj))
    with pytest.raises((ValueError, pickle.UnpicklingError), match=r"forbidden_global|npz_object|non_str|forbidden"):
        fam.read_serving_feature_history(
            p_bucket, p_source, signal_date=dates_vocab[-1], seq_len=20, min_universe_size=n_syms,
        )
    assert _MASTER_POISON_HITS == []

    # M3 poison test 2 (UNREAD key `sequence_records`): reader skips unread column, succeeds bit-exact,
    # AND NEVER executes the poison payload.
    _MASTER_POISON_HITS.clear()
    poison_seq = np.empty(1, dtype=object)
    poison_seq[0] = _MasterPoisonPayload("sequence_records_unread")
    u_bucket, u_source, _ = _make_bucket_and_source(
        _pack_shard(np.asarray(row_dates.tolist(), dtype=object), poison_seq)
    )
    u_win = fam.read_serving_feature_history(
        u_bucket, u_source, signal_date=dates_vocab[-1], seq_len=20, min_universe_size=n_syms,
    )
    assert np.array_equal(u_win["x_seq"], win["x_seq"])
    assert _MASTER_POISON_HITS == []


def test_daily_rg_28_rejects_wrong_channel_order():
    # Kills mutation C1 (r2 suggestion 1): mismatched channel order MUST fail closed
    data = _synthetic_panel_data(n_days=5, n_syms=6)
    ch = list(fam.master_channels())
    swapped = [ch[1], ch[0], *ch[2:]]
    with pytest.raises(ValueError, match="master_channel_order_contract_mismatch"):
        fam.daily_rg_28(data["X_raw"][:, :28], data["row_dates"], channels=swapped)


def test_c5_format_gate_and_single_owner_source_check():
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
    assert "RESID3_FACTORS" not in src
    assert "from .variant_transforms import daily_rank_gauss, load_pool_contract, resid3_targets" in src
    assert len(fam.SERVING_GCS_READ_PATHS) >= 5
