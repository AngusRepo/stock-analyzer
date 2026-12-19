"""Unit tests for R33 decoupling data transforms & feature pool contract (#713-D1 / Card #718)."""
from __future__ import annotations

import hashlib
import io
import json
import sys
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pytest
from scipy.special import ndtri
from scipy.stats import rankdata

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "ml-controller") not in sys.path:
    sys.path.append(str(ROOT / "ml-controller"))

from app import market_conditioner as mc
from app import research_arms as ra
from app import research_data_arms as rda
from app import variant_transforms as vt
from app.canonical_adjusted_prep import _manifest_checksum, _sequence_manifest_checksum
from app.formal_feature_contract import FEATURES131, FEATURES131_SHA256
from app.target_rank_scope import recompute_global_cross_sectional_rank


def _business_days(n: int, start: date = date(2026, 1, 2)) -> list[str]:
    out: list[str] = []
    cur = start
    while len(out) < n:
        if cur.weekday() < 5:
            out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


def _wave1_reference_daily_rank_gauss(X: np.ndarray, date_arr: np.ndarray) -> np.ndarray:
    """Exact copy of wave1_mac_fast.py:98-123 for bit-level parity verification."""
    n, p = X.shape
    X_rg = np.zeros((n, p), dtype=np.float32)
    order = np.argsort(date_arr, kind="mergesort")
    sorted_dates = date_arr[order]
    splits = np.flatnonzero(sorted_dates[1:] != sorted_dates[:-1]) + 1
    starts = np.concatenate([[0], splits])
    ends = np.concatenate([splits, [n]])
    for s, e in zip(starts, ends):
        idx = order[s:e]
        block = X[idx]
        m = len(idx)
        if m < 5:
            continue
        for j in range(p):
            col = block[:, j]
            fin = np.isfinite(col)
            cnt = int(fin.sum())
            if cnt < 5:
                continue
            rk = rankdata(col[fin], method="average")
            u = (rk - 0.5) / cnt
            X_rg[idx[fin], j] = ndtri(np.clip(u, 1e-4, 1.0 - 1e-4)).astype(np.float32)
    return X_rg


def _mock_mkt16_blocks(days: list[str]) -> dict[str, dict]:
    """Sealed history + capture_extra blocks passing market_conditioner.apply_block checks."""
    declared = {row["feature_id"]: row for row in mc.load_contract()["features"]}
    history_cols = [
        name for name, row in declared.items()
        if row.get("status") == "available" and row.get("block") == "history" and name not in FEATURES131
    ]
    extra_cols = [
        name for name, row in declared.items()
        if row.get("status") == "available" and row.get("block") == "capture_extra"
    ]
    h_vals = {d: [float(i + 1) * 0.01 + j * 0.1 for j in range(len(history_cols))] for i, d in enumerate(days)}
    e_vals = {d: [float(i + 2) * 0.02 + j * 0.2 for j in range(len(extra_cols))] for i, d in enumerate(days)}
    return {
        "history": mc.seal_block("history", history_cols, h_vals),
        "capture_extra": mc.seal_block("capture_extra", extra_cols, e_vals),
    }


def _synthetic_prep_data(days: list[str], n_stocks: int = 20, seed: int = 11) -> dict:
    rng = np.random.default_rng(seed)
    n = len(days) * n_stocks
    X = rng.normal(0.0, 1.0, size=(n, len(FEATURES131))).astype(np.float32)
    dates = np.asarray([d for d in days for _ in range(n_stocks)], dtype=object)
    symbols = np.asarray([f"{2000 + s}" for _ in days for s in range(n_stocks)], dtype=object)
    markets = np.asarray(["LISTED" if s % 2 == 0 else "OTC" for _ in days for s in range(n_stocks)], dtype=object)
    # Market-level base columns: constant within each day, varying across days.
    idx_us = FEATURES131.index("us_sentiment_score")
    idx_adv = FEATURES131.index("advance_ratio")
    for di, _ in enumerate(days):
        sl = slice(di * n_stocks, (di + 1) * n_stocks)
        X[sl, idx_us] = np.float32(0.1 * di - 0.5)
        X[sl, idx_adv] = np.float32(0.45 + 0.01 * di)
    target_returns = rng.normal(0.002, 0.03, size=n).astype(float)
    lkd = np.asarray(dates, dtype=object)
    return {
        "X": X,
        "target_returns": target_returns,
        "dates": dates,
        "symbols": symbols,
        "markets": markets,
        "label_known_dates": lkd,
    }


# ── Registry & contract tests ───────────────────────────────────────────────────────────────────


def test_variant_transforms_registered_in_research_data_arms_and_research_arms():
    expected = {
        "daily_rank_gauss",
        "feature_pool:all131",
        "feature_pool:notech38",
        "feature_pool:chipfund21",
        "market_block:mkt16",
        "label_horizon:20",
        "label_resid3",
    }
    assert expected <= set(rda.TRANSFORMS)
    assert set(rda.TRANSFORMS) <= set(ra.DATA_TRANSFORMS)


def test_family_feature_pools_contract_integrity_and_d0_backfill():
    contract = vt.load_pool_contract()
    assert contract["schema_version"] == vt.CONTRACT_SCHEMA
    assert contract["base_feature_count"] == 131
    assert contract["base_feature_names_sha256"] == FEATURES131_SHA256
    assert contract["pools"]["all131"]["feature_count"] == 131
    assert contract["pools"]["all131"]["stock_feature_count"] == 129
    assert contract["pools"]["notech38"]["feature_count"] == 38
    assert contract["pools"]["chipfund21"]["feature_count"] == 21
    assert set(contract["pools"]["chipfund21"]["columns"]) < set(contract["pools"]["notech38"]["columns"])
    assert set(contract["pools"]["notech38"]["columns"]) < set(FEATURES131)
    assert "mode_selected" not in contract["d0_decision"]
    assert "selection_mode" not in contract["d0_decision"]
    assert "board#717" in contract["d0_decision"]["source"]
    assert "D0_DECISION.md" in contract["d0_decision"]["source"]
    assert contract["d0_decision"]["legacy_variant_slots_retired"] is False
    p2 = contract["d0_decision"]["p2_market_block"]
    assert len(p2) == 6 and all(item["use_mkt16"] is True for item in p2.values())
    # Family candidates explicitly declare pool, RG, include_market, and r0_alias settings.
    lgbm_new = contract["family_candidates"]["LightGBM"]["mode_b_new_variants"]
    assert {v["alias"]: (v["pool"], v["include_market"], v["use_rg"], v["r0_alias"]) for v in lgbm_new} == {
        "LightGBM_NOTECH": ("notech38", True, True, "LightGBM_NOTECHM_RG"),
        "LightGBM_CHIPFUND": ("chipfund21", True, True, "LightGBM_CHIPFUNDM_RG"),
    }
    h20_new = contract["family_candidates"]["LightGBM_H20"]["mode_b_new_variants"]
    assert [(v["alias"], v["r0_alias"]) for v in h20_new] == [("LightGBM_H20", "LightGBM_H20M_RG")]
    nca_inc = contract["family_candidates"]["ModernNCA"]["incumbent"]
    assert (nca_inc["pool"], nca_inc["include_market"], nca_inc["use_rg"], nca_inc["r0_alias"]) == (
        "chipfund21", True, True, "ModernNCA_CHIPFUNDM"
    )
    master_cfg = contract["family_candidates"]["MASTER"]
    assert [(v["alias"], v["r0_alias"]) for v in master_cfg["mode_b_configs"]] == [
        ("MASTER", "MASTER_MKT16_5D"),
        ("MASTER_RESID3", "MASTER_MKT16_RESID3"),
    ]
    # Lock exact MASTER 28-channel literal order (R0 transforms.py CHIP_12 + MASTER_PV_16; kills M16/M17).
    assert master_cfg["channels"]["columns"] == [
        "institutional_net",
        "foreign_5d",
        "l1_foreignTrustNet5d",
        "l1_dealerNet5d",
        "dealer_ratio_5d",
        "chip_5d",
        "l1_brokerConcentration",
        "l1_brokerNetAmount5d",
        "margin_balance",
        "margin_change_5d_ts",
        "margin_ratio",
        "short_squeeze_proxy",
        "return_3d",
        "return_5d",
        "l1_return20d",
        "volatility_5d",
        "volatility_20d",
        "vol_ratio_20d",
        "tech_volume_ratio_5",
        "vwap_bias",
        "KMID",
        "KLEN",
        "KUP",
        "KLOW",
        "ma10_bias",
        "ma60_bias",
        "liq_amihud_21d",
        "vol_share_turnover_21d",
    ]
    # Exact wave1_mac_fast.py:183-213 chipfund21 & notech38 sets (no market cols).
    mkt_base = {"us_sentiment_score", "advance_ratio"}
    assert not (set(contract["pools"]["notech38"]["columns"]) & mkt_base)
    assert not (set(contract["pools"]["chipfund21"]["columns"]) & mkt_base)


def test_load_pool_contract_fails_closed_on_tampered_checksum_or_invalid_schema(tmp_path, monkeypatch):
    valid = vt.load_pool_contract()
    tmp_contract = tmp_path / vt.CONTRACT_NAME

    # Tamper a pool member without updating contract_sha256 -> fail closed.
    tampered = json.loads(json.dumps(valid))
    tampered["pools"]["chipfund21"]["columns"][0] = "tampered_col"
    tmp_contract.write_text(json.dumps(tampered), encoding="utf-8")
    monkeypatch.setattr(vt, "_contract_paths", lambda: [tmp_contract])
    vt.load_pool_contract.cache_clear()
    try:
        with pytest.raises(ValueError, match="family_feature_pools_contract_checksum_invalid"):
            vt.load_pool_contract()

        # Invalid schema_version -> fail closed even if checksum were recomputed.
        bad_schema = json.loads(json.dumps(valid))
        bad_schema["schema_version"] = "family-feature-pools-contract-v999"
        unsigned = {k: v for k, v in bad_schema.items() if k != "contract_sha256"}
        bad_schema["contract_sha256"] = hashlib.sha256(
            json.dumps(unsigned, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        tmp_contract.write_text(json.dumps(bad_schema), encoding="utf-8")
        vt.load_pool_contract.cache_clear()
        with pytest.raises(ValueError, match="family_feature_pools_contract_schema_invalid"):
            vt.load_pool_contract()
    finally:
        vt.load_pool_contract.cache_clear()


# ── Daily Rank-Gauss acceptance tests ───────────────────────────────────────────────────────────


def test_daily_rank_gauss_constant_day_and_passthrough_equal_input():
    days = _business_days(3)
    n_per_day = 12
    dates = np.asarray([d for d in days for _ in range(n_per_day)], dtype=object)
    mkt16_add, _ = mc.arm_columns("mkt16")
    names = ["f_normal", "f_const_day", "us_sentiment_score", "advance_ratio", mkt16_add[0], mkt16_add[-1]]
    rng = np.random.default_rng(7)
    X = rng.normal(0.0, 2.0, size=(len(dates), len(names))).astype(np.float64)
    # Column 1 is constant on day 0 and day 2, varying on day 1; include one NaN on day 0.
    X[0:n_per_day, 1] = 3.141592653589
    X[0, 1] = np.nan
    X[2 * n_per_day:3 * n_per_day, 1] = -7.25
    # Passthrough columns: daily constant + one NaN warm-up cell on mkt16 col.
    X[:, 2] = 0.42
    X[:, 3] = 0.61
    X[:, 4] = -0.0123456789
    X[0:n_per_day, 5] = np.nan
    X[n_per_day:, 5] = -2.0

    X_rg, receipt = vt.daily_rank_gauss(X, dates, names)

    # Passthrough columns equal input bit-for-bit (including NaN positions).
    for j in (2, 3, 4, 5):
        np.testing.assert_array_equal(X_rg[:, j], X[:, j])
    assert receipt["passthrough_cols"] == ["us_sentiment_score", "advance_ratio", mkt16_add[0], mkt16_add[-1]]

    # Constant-day column: finite cells equal input unchanged; NaN cell -> 0.0; counted in constant_day_cells.
    assert X_rg[0, 1] == 0.0
    np.testing.assert_array_equal(X_rg[1:n_per_day, 1], X[1:n_per_day, 1])
    np.testing.assert_array_equal(X_rg[2 * n_per_day:3 * n_per_day, 1], X[2 * n_per_day:3 * n_per_day, 1])
    assert receipt["constant_day_cells"] == 2
    assert receipt["transformed_cells"] == 4  # 3 days of f_normal + 1 varying day of f_const_day


@pytest.mark.parametrize("dtype", [np.float32, np.float64])
def test_daily_rank_gauss_is_row_order_invariant(dtype):
    days = _business_days(4)
    n_per_day = 15
    dates = np.asarray([d for d in days for _ in range(n_per_day)], dtype=object)
    names = ["f_a", "f_ties", "f_const", "us_sentiment_score", "market_return_1d"]
    rng = np.random.default_rng(123)
    X = rng.normal(0.0, 1.0, size=(len(dates), len(names))).astype(dtype)
    # Inject ties, NaNs, constant day, and market columns.
    X[:, 1] = np.round(X[:, 1] * 2.0) / 2.0
    X[3, 0] = np.nan
    X[17, 1] = np.inf
    X[:n_per_day, 2] = dtype(9.5)
    X[:, 3] = dtype(0.25)
    X[:, 4] = dtype(-0.015)

    base_out, base_receipt = vt.daily_rank_gauss(X, dates, names)

    for perm_seed in (1, 2, 3):
        perm = np.random.default_rng(perm_seed).permutation(len(dates))
        inv = np.argsort(perm)
        perm_out, perm_receipt = vt.daily_rank_gauss(X[perm], dates[perm], names)
        np.testing.assert_array_equal(perm_out[inv], base_out)
        assert perm_receipt == base_receipt


def test_daily_rank_gauss_bit_exact_with_wave1_mac_fast_on_non_market_columns():
    days = _business_days(5)
    n_per_day = 25
    dates = np.asarray([d for d in days for _ in range(n_per_day)], dtype=object)
    rng = np.random.default_rng(2026)
    non_mkt_names = [f"stock_feat_{i}" for i in range(10)]
    X = rng.normal(0.0, 1.0, size=(len(dates), len(non_mkt_names))).astype(np.float32)
    # Include ties, NaNs, and a <5 finite day on col 9 to test every branch of wave1_mac_fast.py:98-123.
    X[:, 1] = np.floor(X[:, 1] * 3.0).astype(np.float32)
    X[0:3, 2] = np.nan
    X[0:n_per_day - 3, 9] = np.nan  # only 3 finite (<5) on day 0 -> 0.0

    got, receipt = vt.daily_rank_gauss(X, dates, non_mkt_names)
    ref = _wave1_reference_daily_rank_gauss(X, dates.astype(str))

    assert got.dtype == np.float32 and ref.dtype == np.float32
    assert got.tobytes() == ref.tobytes()
    np.testing.assert_array_equal(got, ref)
    assert receipt["constant_day_cells"] == 0
    assert receipt["low_count_cells"] == 1


def test_daily_rank_gauss_universe_guard_fails_closed():
    dates = np.asarray(["2026-01-02"] * 8, dtype=object)
    X = np.arange(16, dtype=np.float32).reshape(8, 2)
    with pytest.raises(ValueError, match="variant_rg_universe_incomplete"):
        vt.daily_rank_gauss(X, dates, ["a", "b"], min_universe_size=100)


# ── Market block + feature pool ordering tests ──────────────────────────────────────────────────


def test_market_block_then_feature_pool_ordering_and_apply_block_delegation(monkeypatch):
    days = _business_days(4)
    data = _synthetic_prep_data(days, n_stocks=10)
    blocks = _mock_mkt16_blocks(days)

    apply_calls = []
    real_apply = mc.apply_block

    def spy_apply(*args, **kwargs):
        apply_calls.append(len(args[2]))
        return real_apply(*args, **kwargs)

    monkeypatch.setattr(mc, "apply_block", spy_apply)

    out_notech, receipts = vt.apply_transform_chain(
        data,
        ["market_block:mkt16", "feature_pool:notech38", "daily_rank_gauss"],
        ctx={"blocks": blocks},
    )
    assert apply_calls == [131]
    assert len(receipts) == 3
    assert receipts[0]["feature_count"] == 145
    assert receipts[1]["feature_count"] == 38 + 16  # 38 stock + 2 base mkt + 14 added mkt16
    assert out_notech["X"].shape == (len(days) * 10, 54)
    assert len(receipts[2]["passthrough_cols"]) == 16

    out_chip, receipts_chip = vt.apply_transform_chain(
        data,
        ["market_block:mkt16", "feature_pool:chipfund21"],
        ctx={"blocks": blocks},
    )
    assert out_chip["X"].shape == (len(days) * 10, 21 + 16)
    assert receipts_chip[1]["feature_count"] == 37

    out_all, receipts_all = vt.apply_transform_chain(
        data,
        ["market_block:mkt16", "feature_pool:all131"],
        ctx={"blocks": blocks},
    )
    assert out_all["feature_names"] == mc.arm_feature_names("mkt16")
    assert out_all["X"].shape[1] == 145

    # Standalone pool selection (no market block attached) matches wave1_mac_fast counts.
    s_notech, r_notech = rda.TRANSFORMS["feature_pool:notech38"](data)
    assert s_notech["X"].shape[1] == 38 and r_notech["include_market"] is False
    s_chip, r_chip = rda.TRANSFORMS["feature_pool:chipfund21"](data)
    assert s_chip["X"].shape[1] == 21 and r_chip["include_market"] is False
    s_all_nomkt, _ = rda.TRANSFORMS["feature_pool:all131"](data, ctx={"include_market": False})
    assert s_all_nomkt["X"].shape[1] == 129


def test_feature_pool_before_market_block_fails_closed():
    days = _business_days(3)
    data = _synthetic_prep_data(days, n_stocks=8)
    blocks = _mock_mkt16_blocks(days)

    with pytest.raises(ValueError, match="variant_transform_order_invalid:market_block_after_feature_pool"):
        vt.apply_transform_chain(data, ["feature_pool:notech38", "market_block:mkt16"], ctx={"blocks": blocks})

    # Even if called directly without apply_transform_chain, market_conditioner.apply_block rejects non-FEATURES131.
    narrowed, _ = rda.TRANSFORMS["feature_pool:notech38"](data)
    with pytest.raises(ValueError, match="market_conditioner_base_not_formal131"):
        rda.TRANSFORMS["market_block:mkt16"](narrowed, ctx={"blocks": blocks})


# ── Label horizon:20 & purge tests ──────────────────────────────────────────────────────────────


class _FakeBlob:
    def __init__(self, payload: bytes):
        self._payload = payload

    def download_as_bytes(self) -> bytes:
        return self._payload


class _FakeBucket:
    def __init__(self, store: dict[str, bytes]):
        self._store = store

    def blob(self, path: str) -> _FakeBlob:
        if path not in self._store:
            raise KeyError(path)
        return _FakeBlob(self._store[path])


def _make_sequence_store(days: list[str], symbols: list[str], *, cost_bps: float = 18.0) -> tuple[_FakeBucket, list[dict]]:
    records = []
    for si, sym in enumerate(symbols):
        opens = [100.0 + si * 2.0 + 0.5 * i for i in range(len(days))]
        closes = [100.4 + si * 2.0 + 0.6 * i for i in range(len(days))]
        records.append({"symbol": sym, "dates": list(days), "open": opens, "close": closes})
    buf = io.BytesIO()
    np.savez(buf, sequence_records=np.array(records, dtype=object))
    batch_bytes = buf.getvalue()
    batch_path = "seq/prep/batch_0.npz"
    seq_manifest = {
        "status": "ready",
        "contract": "sequence_records_v3",
        "output_gcs_prefix": "seq",
        "batch_count": 1,
        "output_checksums": {batch_path: hashlib.sha256(batch_bytes).hexdigest()},
    }
    seq_manifest["manifest_checksum"] = _sequence_manifest_checksum(seq_manifest)
    prep_manifest = {
        "status": "ready",
        "sequence_gcs_prefix": "seq",
        "sequence_manifest_checksum": seq_manifest["manifest_checksum"],
        "roundtrip_cost_bps": cost_bps,
    }
    prep_manifest["manifest_checksum"] = _manifest_checksum(prep_manifest)
    store = {
        batch_path: batch_bytes,
        "seq/prep/sequence_manifest.json": json.dumps(seq_manifest).encode("utf-8"),
        "prep_root/prep/manifest.json": json.dumps(prep_manifest).encode("utf-8"),
    }
    return _FakeBucket(store), records


def test_label_horizon_20_exact_values_lkd_and_purge_invariant():
    days = _business_days(65)
    symbols = [f"{2000 + i}" for i in range(6)]
    bucket, records = _make_sequence_store(days, symbols)

    # Build prep rows covering all 65 days x 6 symbols.
    n = len(days) * len(symbols)
    data = {
        "X": np.zeros((n, len(FEATURES131)), dtype=np.float32),
        "target_returns": np.zeros(n, dtype=float),
        "dates": np.asarray([d for d in days for _ in symbols], dtype=object),
        "symbols": np.asarray([s for _ in days for s in symbols], dtype=object),
        "markets": np.asarray(["LISTED"] * n, dtype=object),
        "label_known_dates": np.asarray([d for d in days for _ in symbols], dtype=object),
    }

    out, receipt = rda.TRANSFORMS["label_horizon:20"](data, ctx={"bucket": bucket, "prep_prefix": "prep_root"})

    # Tail 20 days lack t+20 and are dropped.
    assert receipt["transform"] == "label_horizon:20"
    assert receipt["rows_in"] == 65 * 6
    assert receipt["rows_out"] == 45 * 6
    assert receipt["rows_dropped_no_horizon_label"] == 20 * 6

    day_pos = {d: i for i, d in enumerate(days)}
    rec_by_sym = {r["symbol"]: r for r in records}
    for d, s, ret, lkd in zip(out["dates"], out["symbols"], out["target_returns"], out["label_known_dates"]):
        idx = day_pos[str(d)]
        assert str(lkd) == days[idx + 20]
        rec = rec_by_sym[str(s)]
        expected = rec["close"][idx + 20] / rec["open"][idx + 1] - 1.0 - 0.0018
        assert ret == pytest.approx(expected, abs=1e-12)

    # Purge check: for test_start = days[35], strict purge requires label_known_date < test_start.
    test_start = days[35]
    train_mask = np.asarray([str(lkd) < test_start for lkd in out["label_known_dates"]], dtype=bool)
    assert train_mask.any()
    train_lkd_max = max(str(lkd) for lkd in out["label_known_dates"][train_mask])
    train_sig_max = max(str(d) for d in out["dates"][train_mask])
    assert train_lkd_max < test_start
    assert train_lkd_max == days[34]
    assert train_sig_max == days[14]  # 14 + 20 = 34 < 35 (full 20-session purge gap)

    # Global cross-sectional market|date rank materializes cleanly.
    ranked = recompute_global_cross_sectional_rank(out["target_returns"], out["dates"], out["markets"])
    assert len(ranked) == len(out["target_returns"]) and np.isfinite(ranked).all()


def test_label_horizon_20_rejects_tampered_sequence_checksum():
    days = _business_days(30)
    bucket, _ = _make_sequence_store(days, ["2330", "2317"])
    bucket._store["seq/prep/batch_0.npz"] = b"corrupted"
    data = {
        "X": np.zeros((2, 3), dtype=np.float32),
        "target_returns": np.zeros(2),
        "dates": np.asarray([days[0], days[0]], dtype=object),
        "symbols": np.asarray(["2330", "2317"], dtype=object),
        "markets": np.asarray(["LISTED", "LISTED"], dtype=object),
        "label_known_dates": np.asarray([days[5], days[5]], dtype=object),
    }
    with pytest.raises(ValueError, match="research_transform_sequence_checksum_mismatch"):
        rda.TRANSFORMS["label_horizon:20"](data, ctx={"bucket": bucket, "prep_prefix": "prep_root"})


# ── Label Resid3 tests ──────────────────────────────────────────────────────────────────────────


def test_label_resid3_removes_linear_factor_exposure_and_is_rank_idempotent():
    days = _business_days(3)
    data = _synthetic_prep_data(days, n_stocks=40, seed=99)
    i_r5 = FEATURES131.index("return_5d")
    i_m20 = FEATURES131.index("l1_return20d")
    i_b60 = FEATURES131.index("BETA_60")
    rng = np.random.default_rng(101)
    # Construct target dominated by (return_5d, l1_return20d, BETA_60) plus orthogonal alpha.
    alpha = rng.normal(0.0, 0.2, size=len(data["dates"]))
    data["target_returns"] = (
        1.5 * data["X"][:, i_r5] - 1.2 * data["X"][:, i_m20] + 0.9 * data["X"][:, i_b60] + alpha
    )

    out, receipt = rda.TRANSFORMS["label_resid3"](data)
    assert receipt["transform"] == "label_resid3"
    assert receipt["rows_out"] == receipt["rows_in"] == 120
    assert receipt["days_fit"] == 3

    # Output is already ranked per market|date, so universal_training's global rank rebuild is idempotent.
    reranked = recompute_global_cross_sectional_rank(out["target_returns"], out["dates"], out["markets"])
    np.testing.assert_allclose(reranked, out["target_returns"], atol=1e-12)

    # Correlation with the three neutralized factors drops sharply relative to raw 5d rank.
    raw_rank = recompute_global_cross_sectional_rank(data["target_returns"], data["dates"], data["markets"])
    for col_idx in (i_r5, i_m20, i_b60):
        raw_corr = abs(float(np.corrcoef(raw_rank, data["X"][:, col_idx])[0, 1]))
        res_corr = abs(float(np.corrcoef(out["target_returns"], out["X"][:, col_idx])[0, 1]))
        assert res_corr < raw_corr and res_corr < 0.20


def test_label_resid3_fails_closed_after_pool_without_factors():
    days = _business_days(2)
    data = _synthetic_prep_data(days, n_stocks=15)
    with pytest.raises(ValueError, match="variant_transform_order_invalid:label_resid3_after_feature_pool"):
        vt.apply_transform_chain(data, ["feature_pool:chipfund21", "label_resid3"])
    narrowed, _ = rda.TRANSFORMS["feature_pool:chipfund21"](data)
    with pytest.raises(ValueError, match="variant_transform_resid3_factors_missing"):
        rda.TRANSFORMS["label_resid3"](narrowed)
