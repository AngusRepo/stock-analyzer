"""Card #981 tests: H20 score_only trailing-15d scoring, strict train/val/full-fit isolation,
bit-exact non-regression, 7-fold x 21-day completeness pass, and Colab single-owner path.

Covers all Card #981 acceptance criteria:
1. Synthetic 7-fold x 21-day (147d) 5d-mature cohort: LightGBM_H20 and LightGBM_H20_MKT16O both
   produce 147/147 test days and pass PR #931's controller `evaluate_completeness`.
2. Fixed-seed training invariance: before vs after model `.txt` bytes identical, originally scored
   rows bit-identical (`max_abs_diff == 0.0`), `score_only` rows in train window strictly excluded
   by boolean flag (not merely `label_known_date`).
3. Full-fit invariance & inner-validation isolation: full-fit row count, `feature_medians`,
   inner purged split, CPCV, and full-fit `.txt` model bytes 100% identical before vs after.
4. Daily Rank-Gauss & target rank scope invariance on mixed days (trainable + score_only rows).
5. Receipt accounting: originally dropped, converted to score_only, still dropped (lacking even
   5d target), `score_only_rows`, `score_only_dates`.
6. Non-`label_horizon` candidates bit-identical and free of `score_only` side effects.
7. Colab shim (`scripts/r33_colab`) routes to the exact same `ml-service` trainer with zero
   duplicated `label_horizon` / H20 logic.
"""
from __future__ import annotations

import hashlib
import io
import json
import sys
from pathlib import Path

import numpy as np
import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "ml-controller") not in sys.path:
    sys.path.append(str(ROOT / "ml-controller"))

from app import market_conditioner as mc
from app import purged_cv
from app import research_data_arms as rda
from app import universal_training as ut
from app import variant_challengers as variants
from app import variant_transforms as vt
from app.canonical_adjusted_prep import _sequence_manifest_checksum
from app.formal_feature_contract import FEATURE131_SEMANTIC, FEATURES131, R33_PROFILE
from app.oof_npz_safe import load_oof_npz
from app.sequence_training import CANONICAL_ROUNDTRIP_COST_BPS
from services import r33_roster_selection as sel
from services.active8_release_model_profiles import release_model_payload
from services.active8_release_training_contract import build_release_training_contract
from tests.test_market_conditioner import _raw
from tests.test_market_conditioner_extra import sessions
from tests.test_market_conditioner_release import _blocks, small_market  # noqa: F401
from tests.test_mkt16o_pr2b_candidates import _full_blocks_with_official
from tests.test_variant_column_contract_f0 import _MemBucket


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _mature_5d_prep(
    days: list[str],
    *,
    prefix: str = "universal",
    n_syms: int = 24,
    seed: int = 981,
    extra_tail_sessions: int = 5,
    mid_history_suspend: tuple[str, int] | None = None,
    drop_5d_rows: list[tuple[int, str]] | None = None,
) -> tuple[_MemBucket, bytes, dict, list[str], list[str], dict]:
    """Build a sealed prep + sequence archive with exact `extra_tail_sessions` trailing bars.

    With `extra_tail_sessions=5` (matching a real 5d-mature monthly cohort where end_date = cal[-6]),
    the last 15 signal dates have valid 5d targets (`t+5`) but NO 20d target (`t+20 >= len(cal)`).
    Optionally removes bar `t+20` for `(sym, day_idx)` (`mid_history_suspend`) to create a mid-history
    mixed day where 1 symbol has a valid 5d target and no 20d target while other symbols have 20d.
    """
    rng = np.random.default_rng(seed)
    n_days = len(days)
    syms = [f"{2300 + i}" for i in range(n_syms)]
    last_dt = np.datetime64(days[-1])
    extra_days = [str(np.busday_offset(last_dt, k, roll="forward")) for k in range(1, extra_tail_sessions + 1)]
    full_cal = list(days) + extra_days

    row_dates = np.repeat(np.asarray(days), n_syms)
    row_syms = np.tile(np.asarray(syms), n_days)
    n = len(row_dates)
    X = rng.normal(0.0, 1.0, size=(n, len(FEATURES131))).astype(np.float32)
    us_idx = FEATURES131.index("us_sentiment_score")
    adv_idx = FEATURES131.index("advance_ratio")
    for di, d in enumerate(days):
        m = row_dates == d
        X[m, us_idx] = 0.1 + 0.002 * di
        X[m, adv_idx] = 0.5 + 0.003 * (di % 10)

    w_idx = [FEATURES131.index("l1_eps"), FEATURES131.index("l1_roe"), FEATURES131.index("margin_balance")]
    target_returns = (
        0.04 * X[:, w_idx[0]] + 0.03 * X[:, w_idx[1]] - 0.02 * X[:, w_idx[2]]
        + rng.normal(0.0, 0.01, size=n)
    ).astype(np.float64)
    lkd = np.repeat(np.asarray(full_cal[5 : n_days + 5]), n_syms).astype(object)
    markets = np.full(n, "TWSE", dtype="<U8")
    sectors = np.full(n, "tech", dtype="<U8")

    # Optional rows lacking even a valid 5d target (NaN return or invalid lkd).
    if drop_5d_rows:
        for row_pos, mode in drop_5d_rows:
            if mode == "nan_return":
                target_returns[row_pos] = np.nan
            elif mode == "empty_lkd":
                lkd[row_pos] = ""
            elif mode == "same_day_lkd":
                lkd[row_pos] = row_dates[row_pos]

    y_rank = np.clip(0.5 + np.nan_to_num(target_returns, nan=0.0), 0.0, 1.0).astype(np.float64)

    seq_records = []
    for s in syms:
        base_price = 50.0 + float(rng.uniform(0, 50))
        rets = rng.normal(0.0005, 0.015, size=len(full_cal))
        closes = base_price * np.exp(np.cumsum(rets))
        opens = closes * (1.0 + rng.normal(0.0, 0.002, size=len(full_cal)))
        rec_dates = list(full_cal)
        rec_opens = opens.astype(float).tolist()
        rec_closes = closes.astype(float).tolist()
        if mid_history_suspend is not None and s == mid_history_suspend[0]:
            # Remove the bar at `day_idx + 20` so `(s, days[day_idx])` lacks a 20d exit bar
            # while still retaining its valid 5d target (`days[day_idx + 5]`).
            drop_bar_idx = mid_history_suspend[1] + 20
            rec_dates.pop(drop_bar_idx)
            rec_opens.pop(drop_bar_idx)
            rec_closes.pop(drop_bar_idx)
        seq_records.append({
            "symbol": s,
            "dates": rec_dates,
            "open": rec_opens,
            "close": rec_closes,
        })

    seq_prefix = f"{prefix}/seq"
    seq_buf = io.BytesIO()
    np.savez(seq_buf, sequence_records=np.asarray(seq_records, dtype=object))
    seq_batch_bytes = seq_buf.getvalue()
    seq_batch_path = f"{seq_prefix}/prep/batch_0.npz"
    seq_manifest = {
        "schema_version": "sequence-prep-manifest-v1",
        "status": "ready",
        "batch_count": 1,
        "output_checksums": {seq_batch_path: _sha(seq_batch_bytes)},
    }
    seq_manifest["manifest_checksum"] = _sequence_manifest_checksum(seq_manifest)
    seq_manifest_bytes = json.dumps(seq_manifest, sort_keys=True).encode("utf-8")

    prep_buf = io.BytesIO()
    np.savez(
        prep_buf,
        X=X,
        y=y_rank,
        target_returns=target_returns,
        dates=row_dates,
        sectors=sectors,
        symbols=row_syms,
        markets=markets,
        label_known_dates=lkd.astype("<U10"),
        missingness_rates=np.zeros(len(FEATURES131), dtype=np.float64),
    )
    prep_batch_bytes = prep_buf.getvalue()
    fn_bytes = json.dumps(list(FEATURES131)).encode("utf-8")
    prep_batch_path = f"{prefix}/prep/batch_0.npz"
    fn_path = f"{prefix}/prep/feature_names.json"

    prep_manifest = {
        "status": "ready",
        "batch_count": 1,
        "batch_rows": [n],
        "roundtrip_cost_bps": float(CANONICAL_ROUNDTRIP_COST_BPS),
        "sequence_gcs_prefix": seq_prefix,
        "sequence_manifest_checksum": seq_manifest["manifest_checksum"],
        "output_checksums": {
            fn_path: _sha(fn_bytes),
            prep_batch_path: _sha(prep_batch_bytes),
        },
    }
    prep_manifest["manifest_checksum"] = _sha(json.dumps(prep_manifest, sort_keys=True).encode("utf-8"))
    prep_manifest_bytes = json.dumps(prep_manifest, sort_keys=True).encode("utf-8")

    bucket = _MemBucket()
    bucket.values[fn_path] = fn_bytes
    bucket.values[prep_batch_path] = prep_batch_bytes
    bucket.values[f"{prefix}/prep/manifest.json"] = prep_manifest_bytes
    bucket.values[seq_batch_path] = seq_batch_bytes
    bucket.values[f"{seq_prefix}/prep/sequence_manifest.json"] = seq_manifest_bytes
    raw_arrays = {
        "X": X,
        "target_returns": target_returns,
        "dates": row_dates,
        "symbols": row_syms,
        "markets": markets,
        "label_known_dates": lkd.astype("<U10"),
        "feature_names": list(FEATURES131),
    }
    return bucket, prep_batch_bytes, prep_manifest, syms, full_cal, raw_arrays


def _make_old_behavior_apply_transform(orig_apply):
    """Simulate pre-Card-#981 behavior: drop every `score_only` row right after `label_horizon:20`
    (so `daily_rank_gauss` and training see ONLY trainable rows with a valid 20d label)."""
    def _legacy_apply(ident, arrays, *, ctx=None):
        steps = variants.transform_steps(ident["data_transform"])
        cur = arrays
        receipts = []
        for step in steps:
            cur, rec = rda.TRANSFORMS[step](cur, ctx=ctx or {})
            if step.startswith("label_horizon:") and "score_only" in cur:
                keep = ~np.asarray(cur["score_only"], dtype=bool)
                cur = {
                    **{k: cur[k][keep] for k in rda.ROW_KEYS},
                    **({"feature_names": list(cur["feature_names"])} if "feature_names" in cur else {}),
                }
            receipts.append(rec)
        return cur, {
            "transform": ident["data_transform"],
            "steps": list(steps),
            "rows_in": int(len(arrays["dates"])),
            "rows_out": int(len(cur["dates"])),
            "rows_dropped": int(len(arrays["dates"]) - len(cur["dates"])),
            "feature_count": int(cur["X"].shape[1]),
            "feature_names": list(cur.get("feature_names") or []),
            "step_receipts": receipts,
        }
    return _legacy_apply


# ── 1. Transform & Receipt Accounting ────────────────────────────────────────────────────────────


def test_label_horizon_20_score_only_retains_valid_5d_and_drops_invalid_5d():
    """Rows lacking 20d label with valid 5d label become `score_only=True` with original 5d
    target_return/label_known_date; rows lacking even valid 5d label remain dropped."""
    all_days = [str(d)[:10] for d in sessions(60)]
    days = all_days[:50]
    n_syms = 20
    # Drop 2 tail rows from having valid 5d labels (indices inside the trailing 15 days).
    tail_start_row = (len(days) - 15) * n_syms
    bucket, _, _, syms, full_cal, raw = _mature_5d_prep(
        days,
        n_syms=n_syms,
        extra_tail_sessions=5,
        mid_history_suspend=(syms_first := "2300", 10),
        drop_5d_rows=[(tail_start_row, "nan_return"), (tail_start_row + 1, "empty_lkd")],
    )
    assert syms[0] == syms_first

    out, rec = rda.TRANSFORMS["label_horizon:20"](raw, ctx={"bucket": bucket, "prep_prefix": "universal"})

    # Trailing 15 days x 20 syms = 300 rows without 20d label.
    # Plus mid-history suspended bar at idx=30 for symbol 2300 removes 20d label for:
    #   day_idx=10 (outcome_date=idx 30 missing), day_idx=29 (entry_date=idx 30 missing),
    #   and day_idx=30 (signal_date=idx 30 missing from record dates) -> 3 rows on mixed days!
    # Total without 20d label = 303; 2 lack valid 5d label (still dropped); 301 converted to score_only!
    assert rec["rows_in"] == 50 * n_syms
    assert rec["rows_still_dropped_no_base_label"] == 2
    assert rec["rows_out"] == 50 * n_syms - 2
    assert rec["rows_dropped_no_horizon_label"] == 303
    assert rec["rows_dropped_no_horizon_label"] == rec["rows_converted_to_score_only"] + rec["rows_still_dropped_no_base_label"]
    assert rec["score_only_rows"] == rec["rows_converted_to_score_only"] == 301
    assert rec["trainable_rows"] + rec["score_only_rows"] == rec["rows_out"]
    # 15 tail days + 3 mid-history mixed days (day_idx=10, 29, 30) = 18 distinct score_only dates.
    assert rec["score_only_dates"] == 18
    assert "score_only" in out and out["score_only"].dtype == np.bool_
    assert int(out["score_only"].sum()) == 301

    # Verify every score_only row kept its EXACT original 5d target_return & label_known_date.
    orig_by_key = {
        (str(d)[:10], str(s)): (float(r), str(l)[:10])
        for d, s, r, l in zip(raw["dates"], raw["symbols"], raw["target_returns"], raw["label_known_dates"])
    }
    so = out["score_only"]
    for d, s, r, l in zip(out["dates"][so], out["symbols"][so], out["target_returns"][so], out["label_known_dates"][so]):
        exp_r, exp_l = orig_by_key[(str(d)[:10], str(s))]
        assert float(r) == exp_r
        assert str(l)[:10] == exp_l
        assert str(l)[:10] > str(d)[:10]

    # Verify trainable rows keep exact 20d label_known_date == full_cal[idx + 20].
    cal_idx = {d: i for i, d in enumerate(full_cal)}
    tr = ~so
    for d, l in zip(out["dates"][tr], out["label_known_dates"][tr]):
        assert str(l)[:10] == full_cal[cal_idx[str(d)[:10]] + 20]


# ── 2. Daily Rank-Gauss & Target Rank Invariance on Mixed Days ──────────────────────────────────


def test_daily_rank_gauss_and_target_rank_invariance_on_mixed_days():
    """Adding score_only rows (both pure tail days and mid-history mixed days) MUST leave
    daily_rank_gauss features and cross-sectional target ranks y BIT-IDENTICAL on all trainable rows."""
    all_days = [str(d)[:10] for d in sessions(60)]
    days = all_days[:50]
    bucket, _, _, syms, _, raw = _mature_5d_prep(
        days,
        n_syms=20,
        extra_tail_sessions=5,
        mid_history_suspend=("2300", 12),
    )
    out, _ = rda.TRANSFORMS["label_horizon:20"](raw, ctx={"bucket": bucket, "prep_prefix": "universal"})
    so = out["score_only"]
    tr = ~so
    assert so.any() and tr.any()
    # Confirm there is at least one mixed day (both trainable and score_only on the same date).
    mixed_days = set(out["dates"][tr].tolist()) & set(out["dates"][so].tolist())
    assert len(mixed_days) >= 1

    # Baseline: ONLY trainable rows (pre-Card-#981 behavior).
    X_rg_base, _ = vt.daily_rank_gauss(out["X"][tr], out["dates"][tr], FEATURES131)
    y_base = ut._recompute_target_rank_with_score_only(
        out["target_returns"][tr], out["dates"][tr], out["markets"][tr], None
    )

    # New: full arrays with score_only mask.
    X_rg_new, _ = vt.daily_rank_gauss(out["X"], out["dates"], FEATURES131, score_only=so)
    y_new = ut._recompute_target_rank_with_score_only(
        out["target_returns"], out["dates"], out["markets"], so
    )

    assert np.array_equal(X_rg_new[tr], X_rg_base), "daily_rank_gauss shifted trainable features!"
    assert np.array_equal(y_new[tr], y_base), "target rank y shifted trainable labels!"
    assert np.isfinite(X_rg_new[so]).all()
    assert np.isfinite(y_new[so]).all()

    # Pure score-only tail days match serving daily_rank_gauss bit-for-bit.
    tail_day = days[-1]
    tail_mask = out["dates"] == tail_day
    assert so[tail_mask].all()
    X_tail_serving, _ = vt.daily_rank_gauss(out["X"][tail_mask], out["dates"][tail_mask], FEATURES131)
    assert np.array_equal(X_rg_new[tail_mask], X_tail_serving)


# ── 3. Acceptance #1 & #5: 7-fold x 21-day (147/147) + PR #931 evaluate_completeness ──────────────


def test_h20_and_h20_mkt16o_7fold_x_21d_produce_147_of_147_days_and_pass_completeness(
    monkeypatch, small_market
):
    """Card #981 Acceptance #1 & #5: on a 5d-mature synthetic cohort with 7 folds x 21 test days
    (147 days), BOTH LightGBM_H20 and LightGBM_H20_MKT16O produce 147/147 test days (with 15
    score_only dates in w6) and PASS PR #931's controller `evaluate_completeness`."""
    import modal_app

    # 270 sessions for market conditioner blocks; 210 prep signal days + 5 trailing sessions = 5d mature.
    # 7 folds x 21 test days = 147 test days (days[63..209]), training window starts at days[0].
    full_blocks, cut_strs = _full_blocks_with_official(sessions(280))
    days = cut_strs[-215:-5]  # 210 signal days; 5 trailing sessions remain in full_blocks!
    assert len(days) == 210
    n_syms = 20
    bucket, batch_bytes, _, syms, _, raw = _mature_5d_prep(
        days, n_syms=n_syms, extra_tail_sessions=5, seed=9811
    )

    monkeypatch.setattr(mc, "build_blocks", lambda b, m: full_blocks)
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", batch_bytes)])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})

    # 7 folds x 21 test days = 147 test days; w6 ends on days[-1] (5d-mature end of cohort!).
    first_test_idx = 210 - 7 * 21  # 63 (gives >=43 trainable 20d days even for w0 -> 43*20 = 860 >= 500)
    windows = []
    expected_fold_dates: dict[str, list[str]] = {}
    for f in range(7):
        te_s = first_test_idx + f * 21
        te_e = te_s + 20
        windows.append({
            "window_id": f,
            "train_start": days[0],
            "train_end": days[te_s - 1],
            "test_start": days[te_s],
            "test_end": days[te_e],
        })
        expected_fold_dates[f"w{f}"] = days[te_s : te_e + 1]
    assert sum(len(ds) for ds in expected_fold_dates.values()) == 147

    orig_5d_by_key = {
        (str(d)[:10], str(s)): (float(r), str(l)[:10])
        for d, s, r, l in zip(raw["dates"], raw["symbols"], raw["target_returns"], raw["label_known_dates"])
    }

    oof_rows: list[dict] = []
    for slot, alias in (("lgbm_h20", "LightGBM_H20"), ("lgbm_h20_mkt16o", "LightGBM_H20_MKT16O")):
        all_alias_dates: set[str] = set()
        for win in windows:
            fold_id = f"w{win['window_id']}"
            fold = modal_app._wf_fold_train_payload(
                {"prep_gcs_prefix": "universal"},
                win,
                cohort_id="c981",
                batch_count=1,
                full137=True,
                feature_semantic=FEATURE131_SEMANTIC,
                generation_mode="purged_oof",
            )
            payload = {
                **fold,
                **release_model_payload("LightGBM", schema_version=R33_PROFILE),
                **variants.LIFECYCLE_SLOTS[slot]["payload_config"],
                "oof_challenger": True,
            }
            res = _raw(modal_app.train_wf_tree_variant_challenger)(payload)
            assert "error" not in res, (alias, fold_id, res)
            oof_path = res["oof_artifact"]["path"]
            npz = load_oof_npz(bucket.values[oof_path], legacy=False)
            meta = json.loads(str(npz["metadata"].item()))
            split_meta = meta["split_metadata"]

            fold_dates = [str(d)[:10] for d in npz["dates"].tolist()]
            fold_syms = [str(s) for s in npz["symbols"].tolist()]
            fold_scores = np.asarray(npz["raw_scores"], dtype=float).tolist()
            fold_targets = np.asarray(npz["targets"], dtype=float).tolist()
            fold_lkds = [str(l)[:10] for l in npz["label_known_dates"].tolist()]

            assert sorted(set(fold_dates)) == expected_fold_dates[fold_id], (alias, fold_id)
            assert split_meta["train_label_known_max"] < win["test_start"]
            if win["window_id"] == 6:
                assert split_meta["score_only_dates"] == 15
                assert split_meta["score_only_rows"] == 15 * n_syms
                assert split_meta["score_only_date_values"] == days[-15:]
                so_day_set = set(days[-15:])
                for d, s, t, l in zip(fold_dates, fold_syms, fold_targets, fold_lkds):
                    if d in so_day_set:
                        exp_r, exp_l = orig_5d_by_key[(d, s)]
                        assert t == pytest.approx(exp_r, abs=0.0)
                        assert l == exp_l
            else:
                assert split_meta["score_only_dates"] == 0
                assert split_meta["score_only_rows"] == 0

            all_alias_dates.update(fold_dates)
            for d, s, sc, tg, lk in zip(fold_dates, fold_syms, fold_scores, fold_targets, fold_lkds):
                oof_rows.append({
                    "prediction_date": d,
                    "symbol": s,
                    "market_segment": "TWSE",
                    "model_name": alias,
                    "raw_score": float(sc),
                    "target_return": float(tg),
                    "label_known_date": lk,
                    "fold_id": fold_id,
                    "entry_limit_up": False,
                })
        assert len(all_alias_dates) == 147, (alias, len(all_alias_dates))

    # Run PR #931 controller `evaluate_completeness` on both H20 models!
    oof_df = pl.DataFrame(oof_rows)
    pool_by_date = {d: set(syms) for ds in expected_fold_dates.values() for d in ds}
    comp, declared = sel.evaluate_completeness(
        oof=oof_df,
        pool_by_date=pool_by_date,
        candidates=["LightGBM_H20", "LightGBM_H20_MKT16O"],
        folds=[f"w{f}" for f in range(7)],
        expected_fold_dates=expected_fold_dates,
    )
    assert sum(len(ds) for ds in declared.values()) == 147
    for alias in ("LightGBM_H20", "LightGBM_H20_MKT16O"):
        c = comp[alias]
        assert c["passed"] is True, (alias, c)
        assert c["reason"] is None
        assert c["expected_dates"] == 147
        assert c["observed_dates"] == 147
        assert c["missing_dates_count"] == 0
        assert c["constant_score_days_count"] == 0
        assert c["low_coverage_days_count"] == 0
        assert c["min_pool_coverage"] == pytest.approx(1.0)


# ── 4. Acceptance #2 & Mutation M1: Fixed-Seed Fold Training Invariance ──────────────────────────


def test_fixed_seed_fold_training_invariance_and_bit_exact_scores(monkeypatch, small_market):
    """Card #981 Acceptance #2 (and kills M1):
    With BOTH trailing 15 score_only test days AND mid-history score_only rows INSIDE the training
    window (whose 5d label_known_date < test_start!), the new code MUST produce:
    - 100% byte-identical LightGBM model `.txt` dump vs pre-Card-#981 drop behavior,
    - 100% bit-identical (`max_abs_diff == 0.0`) scores on all originally scored test rows,
    - identical `train_samples` and `train_label_known_max`,
    - full 21/21 test days (including 15 new score_only days) in the OOF artifact.
    """
    import modal_app

    blocks, cut = _blocks(sessions(160))
    days = [str(d)[:10] for d in cut[-95:-5]]  # 90 signal days; 5 trailing sessions -> 15 tail score_only days
    n_syms = 25
    # Also inject a mid-history suspension at day_idx=15 (well inside train window [0..68] with
    # 5d lkd = days[20] << test_start = days[69], so label_known_date alone would NOT block it!).
    bucket_new, batch_bytes, _, syms, _, _ = _mature_5d_prep(
        days, n_syms=n_syms, extra_tail_sessions=5, mid_history_suspend=("2300", 15), seed=9812
    )
    bucket_old = _MemBucket()
    bucket_old.values = dict(bucket_new.values)

    window = {"window_id": 6, "train_start": days[0], "train_end": days[68], "test_start": days[69], "test_end": days[89]}
    fold = modal_app._wf_fold_train_payload(
        {"prep_gcs_prefix": "universal"},
        window,
        cohort_id="c-inv",
        batch_count=1,
        full137=True,
        feature_semantic=FEATURE131_SEMANTIC,
        generation_mode="purged_oof",
    )
    payload = {
        **fold,
        **release_model_payload("LightGBM", schema_version=R33_PROFILE),
        **variants.LIFECYCLE_SLOTS["lgbm_h20"]["payload_config"],
        "oof_challenger": True,
    }

    monkeypatch.setattr(mc, "build_blocks", lambda b, m: blocks)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", batch_bytes)])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})

    # 1. Run BEFORE (legacy behavior dropping all score_only rows after label_horizon:20).
    orig_apply = variants.apply_transform
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket_old)
    monkeypatch.setattr(variants, "apply_transform", _make_old_behavior_apply_transform(orig_apply))
    res_old = _raw(modal_app.train_wf_tree_variant_challenger)(payload)
    assert "error" not in res_old, res_old

    # 2. Run AFTER (real Card #981 implementation).
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket_new)
    monkeypatch.setattr(variants, "apply_transform", orig_apply)
    res_new = _raw(modal_app.train_wf_tree_variant_challenger)(payload)
    assert "error" not in res_new, res_new

    ver = res_new["version"]
    model_path = f"universal/frozen_models/lightgbm_h20/{ver}.txt"
    meta_path = f"universal/frozen_models/lightgbm_h20/metadata_{ver}.json"
    assert bucket_new.values[model_path] == bucket_old.values[model_path], (
        "Model .txt bytes changed after adding score_only rows!"
    )

    meta_old = json.loads(bucket_old.values[meta_path].decode("utf-8"))
    meta_new = json.loads(bucket_new.values[meta_path].decode("utf-8"))
    assert meta_new["sample_count"] == meta_old["sample_count"]
    assert meta_new["feature_medians"] == meta_old["feature_medians"]
    assert meta_new["validation_split"]["train_label_known_max"] == meta_old["validation_split"]["train_label_known_max"]
    assert meta_new["validation_split"]["score_only_excluded_from_train_rows"] >= 2

    # Compare OOF predictions: old had only 6 days, new has all 21 days; originally scored rows are BIT-IDENTICAL.
    oof_old = load_oof_npz(bucket_old.values[res_old["oof_artifact"]["path"]], legacy=False)
    oof_new = load_oof_npz(bucket_new.values[res_new["oof_artifact"]["path"]], legacy=False)
    assert len(set(oof_old["dates"].tolist())) == 6
    assert len(set(oof_new["dates"].tolist())) == 21

    old_scores = {
        (str(d)[:10], str(s)): float(v)
        for d, s, v in zip(oof_old["dates"], oof_old["symbols"], oof_old["raw_scores"])
    }
    new_scores = {
        (str(d)[:10], str(s)): float(v)
        for d, s, v in zip(oof_new["dates"], oof_new["symbols"], oof_new["raw_scores"])
    }
    diffs = [abs(new_scores[k] - v) for k, v in old_scores.items()]
    assert max(diffs) == 0.0, f"Originally scored rows drifted: max_abs_diff={max(diffs)}"


# ── 5. Acceptance #3 & Mutations M2 / M3: Full-Fit Invariance & Inner Validation Isolation ───────


def test_fixed_seed_full_fit_invariance_and_inner_validation_isolation(monkeypatch, small_market):
    """Card #981 Acceptance #3 (and kills M2 & M3):
    On a 5d-mature full-fit release run where trailing 15 score_only days have 5d lkd <= run_date
    (so label_known_date alone CANNOT block them!):
    - Full-fit model `.txt` bytes, `sample_count`, `deployment_fit['rows']`, and `feature_medians`
      are 100% IDENTICAL before vs after.
    - Inner purged holdout validation (`purged_train_test_masks` / `purged_train_test_split`),
      `PurgedTimeSeriesCV`, and `CombinatorialPurgedCV` strictly exclude ALL `score_only` rows
      from both inner train and inner validation.
    """
    import modal_app

    blocks, cut = _blocks(sessions(160))
    days = [str(d)[:10] for d in cut[-95:-5]]  # 90 signal days; 5 trailing sessions -> 15 tail score_only days
    n_syms = 25
    bucket_new, batch_bytes, prep_manifest, _, full_cal, _ = _mature_5d_prep(
        days, n_syms=n_syms, extra_tail_sessions=5, mid_history_suspend=("2300", 15), seed=9813
    )
    bucket_old = _MemBucket()
    bucket_old.values = dict(bucket_new.values)

    source_sha = "f" * 40
    run_date = full_cal[-1]
    signal_date_max = days[-1]
    snapshot = {
        "schema_version": "active8-oof-full-fit-prep-lineage-v2",
        "business_date": run_date,
        "snapshot_id": f"snap-981:{run_date}",
        "gcs_prefix": "universal",
        "producer_source_sha": source_sha,
        "manifest_checksum": prep_manifest["manifest_checksum"],
        "source_manifest_checksum": "a" * 64,
        "source_cohort_id": "cohort-981",
        "total_rows": prep_manifest["batch_rows"][0],
        "target_semantic_version": ut.SEQUENCE_RETURN_SEMANTIC_VERSION,
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "feature_imputation_semantic": ut.FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "feature_pool": {
            "schema_version": "active8-oof-full-fit-feature-consensus-v1",
            "path": "universal/feature_pool.json",
            "artifact_checksum": "b" * 64,
        },
        "sequence": {
            "manifest_checksum": prep_manifest["sequence_manifest_checksum"],
        },
    }
    contract = build_release_training_contract(
        run_date=run_date,
        dataset_snapshot=snapshot,
        producer_source_sha=source_sha,
        model_profile_schema_version=R33_PROFILE,
        models=["LightGBM", "LightGBM_H20"],
    )
    tree_payload = {
        "batch_count": 1,
        "gcs_prefix": "universal",
        "output_model_version": "v-rel-981",
        "disable_stale_prep_guard": True,
        "enable_model_cpcv": False,
        "generation_mode": "oof_full_fit_release",
        "candidate_type": "oof_full_fit_release",
        "dataset_snapshot": snapshot,
        "release_training_contract": contract,
        "run_date": run_date,
        "signal_date_max": signal_date_max,
        "label_known_at_max": run_date,
    }
    child_payload = variants.release_children(
        ["LightGBM_H20"],
        tree_payload=tree_payload,
        model_payload=lambda a: release_model_payload(a, schema_version=R33_PROFILE),
    )["LightGBM_H20"]["payload"]

    monkeypatch.setattr(mc, "build_blocks", lambda b, m: blocks)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", batch_bytes)])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", source_sha)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})

    orig_apply = variants.apply_transform

    # Capture inner holdout validation split rows + full-fit rows directly via train_universal_from_gcs.
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket_old)
    monkeypatch.setattr(variants, "apply_transform", _make_old_behavior_apply_transform(orig_apply))
    res_old = _raw(modal_app.train_tree_variant_challenger_release)(child_payload)
    assert "error" not in res_old, res_old

    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket_new)
    monkeypatch.setattr(variants, "apply_transform", orig_apply)
    res_new = _raw(modal_app.train_tree_variant_challenger_release)(child_payload)
    assert "error" not in res_new, res_new

    model_path = "universal/lightgbm_h20/v-rel-981.txt"
    assert bucket_new.values[model_path] == bucket_old.values[model_path], (
        "Full-fit model .txt bytes changed when score_only rows were present!"
    )
    meta_old = res_old["registration"]["metadata"]
    meta_new = res_new["registration"]["metadata"]
    assert meta_new["sample_count"] == meta_old["sample_count"]
    assert meta_new["deployment_fit"]["rows"] == meta_old["deployment_fit"]["rows"]
    assert meta_new["deployment_fit"]["train_range"] == meta_old["deployment_fit"]["train_range"]
    assert meta_new["feature_medians"] == meta_old["feature_medians"]

    # Also verify inner holdout validation (train_samples / test_samples / oos_ic) via direct call.
    ident = variants.identity(child_payload, release=True)
    req = ut.UniversalTrainRequest(**child_payload)
    b_old_2, b_new_2 = _MemBucket(), _MemBucket()
    b_old_2.values = {k: v for k, v in bucket_new.values.items() if "/prep/" in k or "/seq/" in k}
    b_new_2.values = dict(b_old_2.values)

    monkeypatch.setattr(ut, "_get_bucket", lambda: b_old_2)
    monkeypatch.setattr(variants, "apply_transform", _make_old_behavior_apply_transform(orig_apply))
    direct_old = ut.train_universal_from_gcs(req, variant_challenger=ident)

    monkeypatch.setattr(ut, "_get_bucket", lambda: b_new_2)
    monkeypatch.setattr(variants, "apply_transform", orig_apply)
    direct_new = ut.train_universal_from_gcs(req, variant_challenger=ident)

    assert direct_new["total_samples"] == direct_old["total_samples"]
    assert direct_new["train_samples"] == direct_old["train_samples"]
    assert direct_new["test_samples"] == direct_old["test_samples"]
    assert direct_new["results"]["LightGBM"] == direct_old["results"]["LightGBM"]

    # Direct purged_cv inner validation isolation assertions (kills M2 directly).
    d_arr = np.repeat(np.asarray(days), 4)
    so_arr = np.isin(d_arr, days[-15:])
    X_syn = np.zeros((len(d_arr), 2), dtype=float)
    y_syn = np.zeros(len(d_arr), dtype=float)
    tr_m, te_m, _ = purged_cv.purged_train_test_masks(d_arr, test_ratio=0.2, embargo_days=5, score_only=so_arr)
    assert not tr_m[so_arr].any(), "score_only leaked into inner train!"
    assert not te_m[so_arr].any(), "score_only leaked into inner validation!"
    tr_base, te_base, _ = purged_cv.purged_train_test_masks(d_arr[~so_arr], test_ratio=0.2, embargo_days=5)
    assert np.array_equal(tr_m[~so_arr], tr_base)
    assert np.array_equal(te_m[~so_arr], te_base)

    # PurgedTimeSeriesCV & CombinatorialPurgedCV inner CV splits strictly exclude score_only.
    ts_cv = purged_cv.PurgedTimeSeriesCV(n_splits=3, embargo_days=5)
    for tr_i, te_i in ts_cv.split(X_syn, y_syn, d_arr, score_only=so_arr):
        assert not so_arr[tr_i].any() and not so_arr[te_i].any()
    cpcv = purged_cv.CombinatorialPurgedCV(n_groups=5, n_test_groups=1, embargo_days=3)
    for tr_i, te_i in cpcv.split(X_syn, y_syn, d_arr, score_only=so_arr):
        assert not so_arr[tr_i].any() and not so_arr[te_i].any()


# ── 6. Non-label_horizon Candidates Bit-Identical ────────────────────────────────────────────────


def test_non_label_horizon_candidate_unaffected(monkeypatch, small_market):
    """Card #981 A.6: candidates without `label_horizon` have zero `score_only` keys and
    produce bit-identical outputs."""
    import modal_app

    blocks, cut = _blocks(sessions(150))
    days = [str(d)[:10] for d in cut[-95:-5]]
    bucket, batch_bytes, _, _, _, raw = _mature_5d_prep(days, n_syms=25, extra_tail_sessions=5, seed=9814)

    ident = variants.identity({"oof_model_alias": "LightGBM_NOTECH", "output_model_version": "v1", "oof_challenger": True}, release=False)
    out_arrays, receipt = variants.apply_transform(ident, raw, ctx={"blocks": blocks, "feature_names": list(FEATURES131)})
    assert "score_only" not in out_arrays
    assert "score_only_rows" not in receipt
    assert "score_only_dates" not in receipt

    monkeypatch.setattr(mc, "build_blocks", lambda b, m: blocks)
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", batch_bytes)])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})

    window = {"window_id": 6, "train_start": days[0], "train_end": days[68], "test_start": days[69], "test_end": days[89]}
    fold = modal_app._wf_fold_train_payload(
        {"prep_gcs_prefix": "universal"},
        window,
        cohort_id="c-notech",
        batch_count=1,
        full137=True,
        feature_semantic=FEATURE131_SEMANTIC,
        generation_mode="purged_oof",
    )
    payload = {
        **fold,
        **release_model_payload("LightGBM", schema_version=R33_PROFILE),
        **variants.LIFECYCLE_SLOTS["lgbm_notech"]["payload_config"],
        "oof_challenger": True,
    }
    res = _raw(modal_app.train_wf_tree_variant_challenger)(payload)
    assert "error" not in res, res
    oof = load_oof_npz(bucket.values[res["oof_artifact"]["path"]], legacy=False)
    split_meta = json.loads(str(oof["metadata"].item()))["split_metadata"]
    assert "score_only_rows" not in split_meta
    assert "score_only_dates" not in split_meta


# ── 7. Colab Execution Layer Single-Owner Verification ──────────────────────────────────────────


def test_colab_execution_layer_shares_ml_service_code_with_no_duplicate_h20_logic():
    """Card #981 Acceptance #6: `scripts/r33_colab` invokes unmodified `modal_app` orchestrators
    (which call `ml-service/app/universal_training.py` + `variant_transforms.py`) and defines ZERO
    duplicated `label_horizon_transform` / `horizon_targets` logic."""
    colab_root = ROOT / "scripts" / "r33_colab"
    assert colab_root.is_dir()

    run_job_src = (colab_root / "shim" / "run_job.py").read_text(encoding="utf-8")
    assert "walk_forward_orchestrator" in run_job_src
    assert "retrain_orchestrator" in run_job_src

    for py_path in colab_root.rglob("*.py"):
        if "tests" in py_path.parts:
            continue
        text = py_path.read_text(encoding="utf-8")
        assert "def label_horizon_transform" not in text, f"Duplicate transform in {py_path}"
        assert "def horizon_targets" not in text, f"Duplicate horizon_targets in {py_path}"
