"""Card #887 (#747 PR-2b) tests for the 6 official foreign-flow (mkt16o) candidates:
  - LightGBM_NOTECH_MKT16O
  - LightGBM_CHIPFUND_MKT16O
  - LightGBM_H20_MKT16O
  - ModernNCA_MKT16O
  - MASTER_MKT16O
  - MASTER_RESID3_MKT16O

Covers SPEC §1.2, §3.3, §4.3, tasks.md T12-T17, v1.3, and Claude 12/22 requirement
(reuse #890 expected_feature_names + real fold-to-artifact-save for all 6 O-arm candidates +
serving forward pass for all 6 O-arm candidates + bit-exact P-version parity).
"""
from __future__ import annotations

import copy
import hashlib
import io
import json
import sys
from pathlib import Path

import numpy as np
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
CONTROLLER_DIR = str(REPO_ROOT / "ml-controller")
if CONTROLLER_DIR not in sys.path:
    sys.path.insert(0, CONTROLLER_DIR)

from app import market_conditioner as mc
from app import market_conditioner_release as mcr
from app import master_family as master_fam
from app import master_training as master_tr
from app import modernnca_family as nca_fam
from app import modernnca_training as nca_tr
from app import research_arms
from app import research_data_arms
from app import training_policy as tp
from app import variant_challengers as variants
from app import variant_transforms as vt
from app.alpha_model_roster import (
    R33_CHALLENGER_BASE,
    R33_CHALLENGER_MODELS,
    R33_CHALLENGER_SLOTS,
    R33_VARIANT_CHALLENGER_BASE,
)
from app.formal_feature_contract import FEATURE131_SEMANTIC, FEATURES131, R33_PROFILE
from services.active8_release_model_profiles import (
    VARIANT_DATA_TRANSFORMS,
    VARIANT_FEATURE_COUNTS,
    challenger_profiles,
    market_challenger_metadata_blocker,
    master_metadata_blocker,
    modernnca_metadata_blocker,
    release_model_payload,
)
from services.active8_release_training_contract import _model_spec
from tests.test_market_conditioner import _raw, credit_block
from tests.test_market_conditioner_extra import sessions
from tests.test_market_conditioner_official_flow import _official_fixture
from tests.test_market_conditioner_release import _blocks, small_market  # noqa: F401
from tests.test_variant_column_contract_f0 import _sealed_synthetic_prep

OFFICIAL_COLS = (
    "foreign_net_5d_market_official",
    "foreign_consecutive_sell_official",
)
PROXY_COLS = (
    "foreign_net_5d_market",
    "foreign_consecutive_sell",
)
SIX_O_ALIASES = (
    "LightGBM_NOTECH_MKT16O",
    "LightGBM_CHIPFUND_MKT16O",
    "LightGBM_H20_MKT16O",
    "ModernNCA_MKT16O",
    "MASTER_MKT16O",
    "MASTER_RESID3_MKT16O",
)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _full_blocks_with_official(all_days):
    base_blocks, cut = _blocks(all_days)
    cut_strs = [str(d)[:10] for d in cut]
    off_bucket, off_prep, _am_sha, _net_sha = _official_fixture(cut_strs)
    official_block = mc.build_official_flow_block(off_bucket, off_prep)
    full_blocks = {
        **base_blocks,
        "official_flow": official_block,
        "us_credit": credit_block(cut_strs),
    }
    return full_blocks, cut_strs


# ── T12: variant_transforms.py (market_block:mkt16o + default_rg_passthrough + P parity) ─────────


def test_t12_default_rg_passthrough_covers_all_contract_arms_and_registers_mkt16o():
    pt = vt.default_rg_passthrough()
    for col in OFFICIAL_COLS:
        assert col in pt
    for col in PROXY_COLS:
        assert col in pt
    # Every declared arm's added columns are in default_rg_passthrough
    contract = mc.load_contract()
    for arm in contract["arms"]:
        added, _ = mc.arm_columns(arm)
        assert set(added) <= pt
    assert "market_block:mkt16o" in vt.VARIANT_TRANSFORMS
    assert "market_block:mkt16o" in research_data_arms.TRANSFORMS
    assert "market_block:mkt16o" in research_arms.DATA_TRANSFORMS


@pytest.mark.parametrize(
    "o_alias,p_alias,pool_name,expected_count",
    [
        ("LightGBM_NOTECH_MKT16O", "LightGBM_NOTECH", "notech38", 54),
        ("LightGBM_CHIPFUND_MKT16O", "LightGBM_CHIPFUND", "chipfund21", 37),
        ("LightGBM_H20_MKT16O", "LightGBM_H20", "all131", 145),
    ],
)
def test_t12_o_variants_keep_official_cols_through_pool_and_rg_bit_exact(
    monkeypatch, small_market, o_alias, p_alias, pool_name, expected_count
):
    """T12: After select_feature_pool, both official foreign-flow columns remain present (2/2),
    and before/after daily_rank_gauss they are bit-for-bit identical."""
    full_blocks, cut_strs = _full_blocks_with_official(sessions(150))
    days = cut_strs[-90:]
    bucket, _batch_bytes, _manifest, _syms, _cal = _sealed_synthetic_prep(days, n_syms=20, etf_count=0, seed=71)

    def _read_bytes(path: str) -> bytes:
        return bucket.values[path]

    rows, feat_names, _man, _chk = nca_tr.load_prep_matrix(_read_bytes, "universal", 1)
    data = {**rows, "feature_names": feat_names}
    ctx = {"bucket": bucket, "prep_prefix": "universal", "blocks": full_blocks, "feature_names": feat_names}

    # Step 1: market_block:mkt16o
    after_mkt, _ = vt.market_block_mkt16o(data, ctx=ctx)
    assert all(c in after_mkt["feature_names"] for c in OFFICIAL_COLS)
    assert all(c not in after_mkt["feature_names"] for c in PROXY_COLS)

    # Step 2: select_feature_pool
    X_pool, pool_names, pool_rec = vt.select_feature_pool(after_mkt["X"], after_mkt["feature_names"], pool_name)
    assert len(pool_names) == expected_count
    assert pool_names == variants.expected_feature_names(o_alias)
    present_official = [c for c in OFFICIAL_COLS if c in pool_names]
    assert len(present_official) == 2
    assert set(OFFICIAL_COLS) <= set(pool_rec["market_columns_kept"])

    # Step 3: daily_rank_gauss -> official columns MUST be bit-for-bit identical before vs after RG
    X_rg, rg_rec = vt.daily_rank_gauss(X_pool, after_mkt["dates"], pool_names)
    assert set(OFFICIAL_COLS) <= set(rg_rec["passthrough_cols"])
    for col in OFFICIAL_COLS:
        j = pool_names.index(col)
        before_col = np.asarray(X_pool[:, j], dtype=X_rg.dtype)
        after_col = X_rg[:, j]
        assert np.array_equal(before_col, after_col, equal_nan=True)
        assert before_col.tobytes() == after_col.tobytes()

    # Compare against P variant: P has proxy cols, same length, non-official cols bit-identical
    after_p_mkt, _ = vt.market_block_mkt16(data, ctx=ctx)
    X_p_pool, p_names, _ = vt.select_feature_pool(after_p_mkt["X"], after_p_mkt["feature_names"], pool_name)
    X_p_rg, _ = vt.daily_rank_gauss(X_p_pool, after_p_mkt["dates"], p_names)
    assert len(p_names) == len(pool_names)
    diff_positions = [i for i, (a, b) in enumerate(zip(p_names, pool_names)) if a != b]
    assert len(diff_positions) == 2
    for i in range(len(p_names)):
        if i not in diff_positions:
            assert p_names[i] == pool_names[i]
            assert np.array_equal(X_p_rg[:, i], X_rg[:, i], equal_nan=True)


def test_t12_p_variant_outputs_bit_identical_to_pre_pr2b_passthrough(monkeypatch, small_market):
    """T12: Verify P-version (mkt16) transform output matrix SHA256 is bit-exact against old passthrough."""
    full_blocks, cut_strs = _full_blocks_with_official(sessions(150))
    days = cut_strs[-70:]
    bucket, _batch_bytes, _manifest, _syms, _cal = _sealed_synthetic_prep(days, n_syms=18, etf_count=0, seed=73)
    rows, feat_names, _man, _chk = nca_tr.load_prep_matrix(lambda p: bucket.values[p], "universal", 1)
    data = {**rows, "feature_names": feat_names}
    ctx = {"bucket": bucket, "prep_prefix": "universal", "blocks": full_blocks, "feature_names": feat_names}

    added_16, _ = mc.arm_columns("mkt16")
    added_18, _ = mc.arm_columns("mkt18")
    old_passthrough = frozenset((*vt.MKT_BASE_COLUMNS, *added_16, *added_18))

    for p_alias in ("LightGBM_NOTECH", "LightGBM_CHIPFUND", "LightGBM_H20"):
        _fam, _var, transform = variants.variant_base(p_alias)
        steps = variants.transform_steps(transform)
        out_new, _ = vt.apply_transform_chain(data, steps, ctx=ctx)
        sha_new = _sha(np.ascontiguousarray(out_new["X"]).tobytes())

        monkeypatch.setattr(vt, "default_rg_passthrough", lambda: old_passthrough)
        out_old, _ = vt.apply_transform_chain(data, steps, ctx=ctx)
        sha_old = _sha(np.ascontiguousarray(out_old["X"]).tobytes())
        monkeypatch.undo()

        assert sha_new == sha_old
        assert out_new["feature_names"] == out_old["feature_names"]


# ── T13: 3 LightGBM O variants & expected_feature_names reuse (#890) ─────────────────────────────


def test_t13_lightgbm_o_transforms_differ_at_exactly_one_place_and_feature_inventory_guards():
    pairs = (
        ("notech", "notech_mkt16o", "LightGBM_NOTECH", "LightGBM_NOTECH_MKT16O", 54),
        ("chipfund", "chipfund_mkt16o", "LightGBM_CHIPFUND", "LightGBM_CHIPFUND_MKT16O", 37),
        ("h20", "h20_mkt16o", "LightGBM_H20", "LightGBM_H20_MKT16O", 145),
    )
    assert VARIANT_DATA_TRANSFORMS == variants.VARIANT_TRANSFORMS
    profiles = challenger_profiles(schema_version=R33_PROFILE)
    for p_key, o_key, p_alias, o_alias, expected_cnt in pairs:
        p_steps = variants.transform_steps(variants.VARIANT_TRANSFORMS[p_key])
        o_steps = variants.transform_steps(variants.VARIANT_TRANSFORMS[o_key])
        assert len(p_steps) == len(o_steps)
        diffs = [(a, b) for a, b in zip(p_steps, o_steps) if a != b]
        assert diffs == [("market_block:mkt16", "market_block:mkt16o")]
        assert VARIANT_FEATURE_COUNTS[o_key] == expected_cnt
        assert profiles[o_alias]["required_effective_config"]["feature_count"] == expected_cnt
        cols = variants.expected_feature_names(o_alias)
        assert len(cols) == expected_cnt
        meta = tp.build_model_feature_policy_metadata(
            "LightGBM", cols, feature_release_mode="approved_full131_v1", variant_alias=o_alias
        )
        assert meta["feature_count"] == expected_cnt
        # Mutation fails closed
        with pytest.raises(ValueError, match="approved_full131_feature_inventory_mismatch"):
            tp.build_model_feature_policy_metadata(
                "LightGBM", cols[:-1], feature_release_mode="approved_full131_v1", variant_alias=o_alias
            )


# ── T14: ModernNCA_MKT16O (variant_market_arm override, pool contract unchanged) ─────────────────


def test_t14_modernnca_mkt16o_transform_override_and_pool_contract_unchanged():
    pool_name, arm, use_rg, steps = nca_tr._resolve_incumbent_transforms(variant_market_arm="mkt16o")
    assert pool_name == "chipfund21"
    assert arm == "mkt16o"
    assert use_rg is True
    assert steps == ("market_block:mkt16o", "feature_pool:chipfund21", "daily_rank_gauss")

    cols = variants.expected_feature_names("ModernNCA_MKT16O")
    assert len(cols) == 37
    assert all(c in cols for c in OFFICIAL_COLS)
    assert all(c not in cols for c in PROXY_COLS)
    meta = tp.build_model_feature_policy_metadata("ModernNCA", cols, variant_alias="ModernNCA_MKT16O")
    assert meta["feature_count"] == 37
    with pytest.raises(ValueError, match="approved_full131_feature_inventory_mismatch"):
        tp.build_model_feature_policy_metadata("ModernNCA", cols[:-1], variant_alias="ModernNCA_MKT16O")

    # family_feature_pools_v1.json checksum intact and ModernNCA incumbent still mkt16
    contract = vt.load_pool_contract()
    assert contract["family_candidates"]["ModernNCA"]["incumbent"]["market"] == "mkt16"
    assert contract["family_candidates"]["ModernNCA"]["incumbent"]["transforms"] == [
        "market_block:mkt16",
        "feature_pool:chipfund21",
        "daily_rank_gauss",
    ]


# ── T15: MASTER_MKT16O & MASTER_RESID3_MKT16O (gate/arm parameterization + P parity) ─────────────


def test_t15_master_mkt16o_gate_arm_and_feature_schema_and_p_parity(monkeypatch, small_market):
    p_names = master_fam.mkt16_feature_names(arm="mkt16")
    o_names = master_fam.mkt16_feature_names(arm="mkt16o")
    assert len(p_names) == 16 and len(o_names) == 16
    diffs = [(i, a, b) for i, (a, b) in enumerate(zip(p_names, o_names)) if a != b]
    assert len(diffs) == 2
    assert {b for _, _, b in diffs} == set(OFFICIAL_COLS)
    assert {a for _, a, _ in diffs} == set(PROXY_COLS)

    # Invalid gate_mode still raises
    for bad_mode in ("mkt18", "mkt9", "bogus"):
        with pytest.raises(ValueError, match="master_gate_mode_invalid"):
            master_fam._validate_gate_mode(bad_mode)
    with pytest.raises(ValueError, match="master_gate_mode_invalid"):
        master_fam.mkt16_feature_names(arm="none")

    # Training contract model_specs use new master_28ch_t20_mkt16o_v1 schema for O, keep mkt16_v1 for P
    assert _model_spec("MASTER", R33_PROFILE)["feature_schema"] == "master_28ch_t20_mkt16_v1"
    assert _model_spec("MASTER_RESID3", R33_PROFILE)["feature_schema"] == "variant_resid3_over_master_28ch_t20_mkt16_v1"
    assert _model_spec("MASTER_MKT16O", R33_PROFILE)["feature_schema"] == "variant_mkt16o_over_master_28ch_t20_mkt16o_v1"
    assert _model_spec("MASTER_RESID3_MKT16O", R33_PROFILE)["feature_schema"] == (
        "variant_resid3_mkt16o_over_master_28ch_t20_mkt16o_v1"
    )

    # P-version MASTER (gate_mode="mkt16") forward pass deterministic & bit-identical
    from tests.test_master_family import TINY_CFG, _synthetic_panel_data
    d = _synthetic_panel_data(n_days=28, n_syms=10, seed=53)
    tr_idx = np.flatnonzero(d["row_day_idx"] < 20)
    te_idx = np.flatnonzero(d["row_day_idx"] >= 23)
    cfg_p = {**TINY_CFG, "gate_mode": "mkt16", "target": "5d", "n_seeds": 1, "max_epochs": 1, "early_stop": 1}
    b1, _ = master_fam.train_fold(
        d["panel"], d["row_day_idx"], d["row_sym_idx"], d["y5"], d["dates_vocab"], d["label_known"], tr_idx,
        mkt16_by_day=d["mkt16_by_day"], window_id=0, config=cfg_p, device="cpu",
    )
    b2, _ = master_fam.train_fold(
        d["panel"], d["row_day_idx"], d["row_sym_idx"], d["y5"], d["dates_vocab"], d["label_known"], tr_idx,
        mkt16_by_day=d["mkt16_by_day"], window_id=0, config=cfg_p, device="cpu",
    )
    idx1, p1 = master_fam.predict_panel_days(
        b1, d["panel"], d["row_day_idx"], d["row_sym_idx"], te_idx,
        dates_vocab=d["dates_vocab"], mkt16_by_day=d["mkt16_by_day"], device="cpu",
    )
    idx2, p2 = master_fam.predict_panel_days(
        b2, d["panel"], d["row_day_idx"], d["row_sym_idx"], te_idx,
        dates_vocab=d["dates_vocab"], mkt16_by_day=d["mkt16_by_day"], device="cpu",
    )
    assert np.array_equal(idx1, idx2)
    assert p1.tobytes() == p2.tobytes()
    assert b1["mkt16_columns"] == p_names


# ── T16: MASTER O precheck + early report (ml-service side) ──────────────────────────────────────


def test_t16_master_o_precheck_and_early_report_cover_official_flow(monkeypatch, small_market):
    assert set(mcr.MASTER_PRECHECK_ALIASES) == {
        "MASTER", "MASTER_RESID3", "MASTER_MKT16O", "MASTER_RESID3_MKT16O",
    }
    assert mcr._precheck_family_and_arm("MASTER_MKT16O") == ("MASTER", "mkt16o")
    assert mcr._precheck_family_and_arm("MASTER_RESID3_MKT16O") == ("MASTER", "mkt16o")
    assert mcr._precheck_family_and_arm("MASTER") == ("MASTER", "mkt16")
    assert mcr._precheck_family_and_arm("MASTER_RESID3") == ("MASTER", "mkt16")

    full_blocks, cut_strs = _full_blocks_with_official(sessions(150))
    prep_days = list(cut_strs[-60:])
    through = prep_days[-6]
    prep = {
        "manifest_checksum": "a" * 64,
        "signal_date_min": prep_days[0],
        "signal_date_max": prep_days[-1],
        "dates": len(prep_days),
    }

    ok_report = mcr.build_mkt16_coverage_early_report(full_blocks, prep, sessions=prep_days)
    assert ok_report["master_would_fail_closed"] is False
    assert ok_report["master_o_would_fail_closed"] is False
    assert ok_report["master_mkt16o_reason"] is None
    assert ok_report["master_resid3_mkt16o_reason"] is None
    assert "official_flow" in ok_report["blocks"] and ok_report["blocks"]["official_flow"]["ok"] is True

    # Strip tail sessions from official_flow ONLY -> P MASTER stays ok, O MASTER fails closed!
    gapped_o = copy.deepcopy(full_blocks)
    off_vals = {d: v for d, v in gapped_o["official_flow"]["values"].items() if str(d)[:10] <= through}
    gapped_o["official_flow"]["values"] = off_vals
    gapped_o["official_flow"]["block_sha256"] = mc._block_sha(gapped_o["official_flow"]["columns"], off_vals)

    gap_res = mcr.precheck_from_blocks(
        gapped_o, prep, through=through, sessions=prep_days,
        aliases=["ExtraTrees_MKT16", "ExtraTrees_MKT16O", "MASTER", "MASTER_RESID3", "MASTER_MKT16O", "MASTER_RESID3_MKT16O"],
    )
    assert gap_res["ExtraTrees_MKT16"] is None
    assert gap_res["ExtraTrees_MKT16O"] is None  # [start, through] intact
    assert gap_res["MASTER"] is None and gap_res["MASTER_RESID3"] is None
    assert gap_res["MASTER_MKT16O"] is not None and "official_flow" in gap_res["MASTER_MKT16O"]
    assert gap_res["MASTER_RESID3_MKT16O"] is not None and "official_flow" in gap_res["MASTER_RESID3_MKT16O"]

    gap_report = mcr.build_mkt16_coverage_early_report(gapped_o, prep, sessions=prep_days)
    assert gap_report["master_would_fail_closed"] is False
    assert gap_report["master_o_would_fail_closed"] is True
    assert gap_report["blocks"]["official_flow"]["ok"] is False
    assert gap_report["blocks"]["official_flow"]["missing_sessions_count"] == 5


# ── Claude 12/22 Mandatory: Real fold-to-artifact-save for ALL 6 O-arm candidates ────────────────


@pytest.mark.parametrize(
    "slot,alias,expected_count",
    [
        ("lgbm_notech_mkt16o", "LightGBM_NOTECH_MKT16O", 54),
        ("lgbm_chipfund_mkt16o", "LightGBM_CHIPFUND_MKT16O", 37),
        ("lgbm_h20_mkt16o", "LightGBM_H20_MKT16O", 145),
    ],
)
def test_real_fold_saves_artifacts_for_three_lightgbm_o_arms(
    monkeypatch, small_market, slot, alias, expected_count
):
    """Run real Modal fold function (save=True) for all 3 LightGBM mkt16o variants."""
    import modal_app
    from app import universal_training as ut

    full_blocks, cut_strs = _full_blocks_with_official(sessions(150))
    days = cut_strs[-90:]
    bucket, batch_bytes, _manifest, _syms, _cal = _sealed_synthetic_prep(days)

    monkeypatch.setattr(mc, "build_blocks", lambda b, m: full_blocks)
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", batch_bytes)])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})

    window = {"window_id": 1, "train_start": days[0], "train_end": days[55], "test_start": days[65], "test_end": days[-1]}
    fold = modal_app._wf_fold_train_payload(
        {"prep_gcs_prefix": "universal"},
        window,
        cohort_id="c2b",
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
    result = _raw(modal_app.train_wf_tree_variant_challenger)(payload)
    assert "error" not in result, result
    assert result["model"] == alias
    assert result["oof_artifact"]["path"] == f"universal/oof/c2b/w1/{alias.lower()}.npz"
    assert f"universal/oof/c2b/w1/{alias.lower()}.npz" in bucket.values

    version = result["version"]
    model_path = f"universal/frozen_models/{alias.lower()}/{version}.joblib"
    meta_path = f"universal/frozen_models/{alias.lower()}/metadata_{version}.json"
    assert model_path in bucket.values
    assert meta_path in bucket.values
    saved_meta = json.loads(bucket.values[meta_path].decode("utf-8"))
    assert saved_meta["model_name"] == alias
    assert saved_meta["feature_count"] == expected_count
    assert saved_meta["feature_names"] == variants.expected_feature_names(alias)
    assert all(c in saved_meta["feature_names"] for c in OFFICIAL_COLS)
    assert saved_meta["variant_challenger"]["alias"] == alias
    assert market_challenger_metadata_blocker(alias, saved_meta) is None


def test_real_fold_saves_artifacts_for_modernnca_master_and_master_resid3_o_arms(monkeypatch, small_market):
    """Run real Modal fold functions (save=True, real build_blocks path) for
    ModernNCA_MKT16O, MASTER_MKT16O, and MASTER_RESID3_MKT16O."""
    import modal_app
    from app import model_store

    full_blocks, cut_strs = _full_blocks_with_official(sessions(150))
    days = cut_strs[-90:]
    bucket, _batch_bytes, _manifest, _syms, _cal = _sealed_synthetic_prep(days, n_syms=30, etf_count=0, seed=83)

    monkeypatch.setattr(mc, "build_blocks", lambda b, m: full_blocks)
    monkeypatch.setattr(model_store, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)

    orig_nca_cfg = copy.deepcopy(nca_fam.DEFAULT_CONFIG)
    monkeypatch.setattr(
        nca_fam,
        "DEFAULT_CONFIG",
        {**orig_nca_cfg, "d_embed": 16, "d_hidden": 32, "batch_size": 64, "train_bank_size": 32,
         "eval_bank_size": 64, "steps_per_epoch_min": 1, "steps_per_epoch_max": 2},
    )
    orig_master_cfg = copy.deepcopy(master_tr.fam.DEFAULT_CONFIG)
    monkeypatch.setattr(master_tr.fam, "DEFAULT_CONFIG", {**orig_master_cfg, "d_model": 16, "nhead": 4})

    window = {"window_id": 1, "train_start": days[0], "train_end": days[64], "test_start": days[72], "test_end": days[-1]}
    fold = modal_app._wf_fold_train_payload(
        {"prep_gcs_prefix": "universal"},
        window,
        cohort_id="c2b",
        batch_count=1,
        full137=True,
        feature_semantic=FEATURE131_SEMANTIC,
        generation_mode="purged_oof",
    )

    # 4. ModernNCA_MKT16O real fold -> .pt + metadata + OOF .npz saved
    nca_o_payload = {
        **fold,
        **release_model_payload("ModernNCA", schema_version=R33_PROFILE),
        **variants.LIFECYCLE_SLOTS["modernnca_mkt16o"]["payload_config"],
        "oof_challenger": True,
        "device": "cpu",
        "max_epochs": 1,
        "early_stop": 1,
        "n_seeds": 1,
    }
    nca_res = _raw(modal_app.train_modernnca_universal)(nca_o_payload)
    assert "error" not in nca_res, nca_res
    assert nca_res["model"] == "ModernNCA_MKT16O"
    assert nca_res["artifact_path"] in bucket.values
    assert nca_res["metadata_path"] in bucket.values
    assert nca_res["oof_artifact"]["path"] == "universal/oof/c2b/w1/modernnca_mkt16o.npz"
    assert nca_res["oof_artifact"]["path"] in bucket.values
    assert nca_res["metadata"]["feature_names"] == variants.expected_feature_names("ModernNCA_MKT16O")
    assert nca_res["metadata"]["transform_config"]["market_arm"] == "mkt16o"
    assert market_challenger_metadata_blocker("ModernNCA_MKT16O", nca_res["metadata"]) is None
    assert modernnca_metadata_blocker(nca_res["metadata"], expected_model_name="ModernNCA_MKT16O") is None

    # 5. MASTER_MKT16O real fold -> .pt + metadata + OOF .npz saved
    master_o_payload = {
        **fold,
        **release_model_payload("MASTER", schema_version=R33_PROFILE),
        **variants.LIFECYCLE_SLOTS["master_mkt16o"]["payload_config"],
        "oof_challenger": True,
        "device": "cpu",
        "max_epochs": 1,
        "early_stop": 1,
        "n_seeds": 1,
    }
    master_res = _raw(modal_app.train_master_universal)(master_o_payload)
    assert "error" not in master_res, master_res
    assert master_res["model"] == "MASTER_MKT16O"
    assert master_res["artifact_path"] in bucket.values
    assert master_res["metadata_path"] in bucket.values
    assert master_res["oof_artifact"]["path"] == "universal/oof/c2b/w1/master_mkt16o.npz"
    assert master_res["oof_artifact"]["path"] in bucket.values
    assert master_res["metadata"]["gate_mode"] == "mkt16o"
    assert master_res["metadata"]["target"] == "5d"
    assert master_res["metadata"]["mkt16_receipt"]["arm"] == "mkt16o"
    assert market_challenger_metadata_blocker("MASTER_MKT16O", master_res["metadata"]) is None
    assert master_metadata_blocker(master_res["metadata"], expected_model_name="MASTER_MKT16O") is None

    # 6. MASTER_RESID3_MKT16O real fold -> .pt + metadata + OOF .npz saved
    resid3_o_payload = {
        **fold,
        **release_model_payload("MASTER", schema_version=R33_PROFILE),
        **variants.LIFECYCLE_SLOTS["master_resid3_mkt16o"]["payload_config"],
        "oof_challenger": True,
        "device": "cpu",
        "max_epochs": 1,
        "early_stop": 1,
        "n_seeds": 1,
    }
    resid3_res = _raw(modal_app.train_master_universal)(resid3_o_payload)
    assert "error" not in resid3_res, resid3_res
    assert resid3_res["model"] == "MASTER_RESID3_MKT16O"
    assert resid3_res["artifact_path"] in bucket.values
    assert resid3_res["metadata_path"] in bucket.values
    assert resid3_res["oof_artifact"]["path"] == "universal/oof/c2b/w1/master_resid3_mkt16o.npz"
    assert resid3_res["oof_artifact"]["path"] in bucket.values
    assert resid3_res["metadata"]["gate_mode"] == "mkt16o"
    assert resid3_res["metadata"]["target"] == "resid3"
    assert resid3_res["metadata"]["mkt16_receipt"]["arm"] == "mkt16o"
    assert market_challenger_metadata_blocker("MASTER_RESID3_MKT16O", resid3_res["metadata"]) is None
    assert master_metadata_blocker(resid3_res["metadata"], expected_model_name="MASTER_RESID3_MKT16O") is None


# ── T17: End-to-end serving fixture forward pass for ALL 6 O-arm candidates ──────────────────────


def test_t17_serving_forward_pass_all_six_o_arm_candidates(monkeypatch, small_market):
    """T17: Every one of the 6 O-arm candidates succeeds end-to-end on a serving fixture,
    and alias mismatch (e.g. mkt16 artifact under mkt16o alias) fails closed."""
    from types import SimpleNamespace
    from app import batch_prediction
    from app import r33_prep_rows

    full_blocks, cut_strs = _full_blocks_with_official(sessions(150))
    days = cut_strs[-30:]
    sig_day = days[-1]
    n_syms = 24
    bucket, _batch_bytes, prep_manifest, syms, _cal = _sealed_synthetic_prep(days, n_syms=n_syms, etf_count=0, seed=97)
    rows, feat_names, _man, _chk = nca_tr.load_prep_matrix(lambda p: bucket.values[p], "universal", 1)

    sig_mask = rows["dates"] == sig_day
    day_syms = rows["symbols"][sig_mask].tolist()
    day_matrix = rows["X"][sig_mask]
    assert len(day_syms) == n_syms

    # Build serving view + prep_source matching production serving contract
    prep_prefix = "universal"
    rec_body = {
        "schema_version": "oof-forward-prep-v2-immutable-receipt",
        "source_gcs_prefix": prep_prefix,
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "batch_count": 1,
        "feature_names_path": f"{prep_prefix}/prep/feature_names.json",
        "output_checksums": prep_manifest["output_checksums"],
        "signal_date_max": sig_day,
    }
    rec_bytes = json.dumps(rec_body, sort_keys=True).encode("utf-8")
    rec_sha = _sha(rec_bytes)
    bucket.values[f"{prep_prefix}/prep/immutable_receipt.json"] = rec_bytes
    source = {
        "source_gcs_prefix": prep_prefix,
        "source_receipt_checksum": rec_sha,
        "feature_semantic_version": FEATURE131_SEMANTIC,
    }

    views = {
        None: {
            "names": list(feat_names),
            "day_universe_symbols": list(day_syms),
            "day_matrix": day_matrix,
            "signal_date": sig_day,
            "receipt_checksum": rec_sha,
        }
    }
    monkeypatch.setattr(mcr, "serving_blocks", lambda v, bucket_factory=None: full_blocks)

    # 1-3: LightGBM_NOTECH_MKT16O, LightGBM_CHIPFUND_MKT16O, LightGBM_H20_MKT16O via batch_prediction
    class _DummyTreeModel:
        def __init__(self, width: int):
            self.width = width

        def predict(self, X):
            assert X.shape[1] == self.width
            return np.nanmean(np.nan_to_num(X, nan=0.0), axis=1)

    for alias in ("LightGBM_NOTECH_MKT16O", "LightGBM_CHIPFUND_MKT16O", "LightGBM_H20_MKT16O"):
        _fam, variant_key, transform = variants.variant_base(alias)
        exp_cols = variants.expected_feature_names(alias)
        meta = {
            "model_name": alias,
            "feature_names": exp_cols,
            "variant_challenger": {
                "schema_version": variants.ARTIFACT_SCHEMA,
                "alias": alias,
                "base_model": "LightGBM",
                "variant": variant_key,
                "data_transform": transform,
                "receipt": {"transform": transform, "rows_out": n_syms},
            },
        }
        dummy_model = _DummyTreeModel(len(exp_cols))
        monkeypatch.setattr(
            batch_prediction,
            "_load_feature_artifact",
            lambda name, _m=dummy_model, _meta=meta, **kw: (_m, _meta),
        )
        pool = {
            "models": {
                alias: {
                    "version": "v1",
                    "serving_artifact_id": f"art-{alias}",
                    "gcs_path": f"universal/{alias.lower()}/v1.joblib",
                    "metadata_path": f"universal/{alias.lower()}/metadata_v1.json",
                    "checksum": "sha256:" + "1" * 64,
                }
            }
        }
        ctxs = [
            SimpleNamespace(
                req=SimpleNamespace(symbol=s, as_of_date=sig_day),
                rank_scores={},
                raw_scores={},
                model_predictions={},
                model_errors={},
                feature_names=list(feat_names),
            )
            for s in day_syms
        ]
        token = r33_prep_rows.PREP_VIEWS.set(views)
        try:
            batch_prediction._apply_variant_challenger_predictions(ctxs, pool, {alias: "active"})
        finally:
            r33_prep_rows.PREP_VIEWS.reset(token)
        assert all(alias in c.rank_scores and not c.model_errors for c in ctxs), (alias, [c.model_errors for c in ctxs[:3]])

    # 4: ModernNCA_MKT16O via modernnca_batch_predict
    orig_nca_cfg = copy.deepcopy(nca_fam.DEFAULT_CONFIG)
    monkeypatch.setattr(
        nca_fam,
        "DEFAULT_CONFIG",
        {**orig_nca_cfg, "d_embed": 16, "d_hidden": 32, "batch_size": 32, "train_bank_size": 24,
         "eval_bank_size": 32, "steps_per_epoch_min": 1, "steps_per_epoch_max": 1},
    )
    nca_out = nca_tr.train_modernnca_universal(
        {
            "oof_model_alias": "ModernNCA_MKT16O",
            "variant_market_arm": "mkt16o",
            "generation_mode": "oof_full_fit_release",
            "deployment_full_fit": True,
            "full_fit_epochs": 1,
            "n_seeds": 1,
            "gcs_prefix": prep_prefix,
            "batch_count": 1,
            "output_model_version": "v-serve-o",
            "as_of_date": "2099-01-01",
            "signal_date_max": days[-1],
            "label_known_at_max": "2099-01-01",
            "market_conditioner_blocks": full_blocks,
            "device": "cpu",
        },
        bucket=bucket,
        save=True,
    )
    payloads = [{"symbol": s} for s in day_syms[:6]]
    nca_entry = {
        "model_name": "ModernNCA_MKT16O",
        "version": "v-serve-o",
        "gcs_path": nca_out["artifact_path"],
        "checksum": nca_out["checksum"],
    }
    nca_pred = nca_tr.modernnca_batch_predict(payloads, signal_date=sig_day, entry=nca_entry, bucket=bucket, views=views)
    assert nca_pred["n_success"] == len(payloads)
    assert all(r["available"] and np.isfinite(r["rank_score"]) for r in nca_pred["results"])

    # 5-6: MASTER_MKT16O and MASTER_RESID3_MKT16O via master_batch_predict
    orig_master_cfg = copy.deepcopy(master_fam.DEFAULT_CONFIG)
    monkeypatch.setattr(master_fam, "DEFAULT_CONFIG", {**orig_master_cfg, "d_model": 16, "nhead": 4, "min_stocks_per_day": 10})
    monkeypatch.setattr(
        "app.timexer_inference.feature_receipt",
        lambda b, src, sd, expected_semantic=None: {**rec_body, "receipt_checksum": rec_sha},
    )
    for alias, target_mode in (("MASTER_MKT16O", "5d"), ("MASTER_RESID3_MKT16O", "resid3")):
        m_out = master_tr.train_master_universal(
            {
                "oof_model_alias": alias,
                "gate_mode": "mkt16o",
                "target_mode": target_mode,
                "generation_mode": "oof_full_fit_release",
                "deployment_full_fit": True,
                "full_fit_epochs": 1,
                "n_seeds": 1,
                "gcs_prefix": prep_prefix,
                "batch_count": 1,
                "output_model_version": f"v-serve-{alias.lower()}",
                "as_of_date": "2099-01-01",
                "signal_date_max": days[-1],
                "label_known_at_max": "2099-01-01",
                "market_conditioner_blocks": full_blocks,
                "device": "cpu",
            },
            bucket=bucket,
            save=True,
        )
        m_entry = {
            "model_name": alias,
            "version": f"v-serve-{alias.lower()}",
            "gcs_path": m_out["artifact_path"],
            "checksum": m_out["checksum"],
        }
        m_pred = master_tr.master_batch_predict(
            payloads, signal_date=sig_day, entry=m_entry, source=source, bucket=bucket, views=views
        )
        assert m_pred["n_success"] == len(payloads)
        assert m_pred["receipt"]["gate_mode"] == "mkt16o"
        assert m_pred["receipt"]["mkt16_receipt"]["arm"] == "mkt16o"
        assert all(r["available"] and np.isfinite(r["rank_score"]) for r in m_pred["results"])

        # Fail closed if wrong alias is passed for that artifact
        wrong_alias = "MASTER_RESID3_MKT16O" if alias == "MASTER_MKT16O" else "MASTER_MKT16O"
        with pytest.raises(ValueError, match="master_alias_config_mismatch"):
            master_tr.master_batch_predict(
                payloads, signal_date=sig_day, entry={**m_entry, "model_name": wrong_alias},
                source=source, bucket=bucket, views=views,
            )
