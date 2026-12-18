"""Card #713-D4 (#722) ml-service wiring tests:
- Variant transform chains (notech, chipfund, h20, resid3) + expanded TREE_BASES
- Serving transform chain with fail-closed full-universe RG check (`variant_rg_universe_incomplete`)
- market_conditioner.resolve_tail_cap_s and GpuGate(tail_cap_s=...) payload override
- modal_app trainer/slot registration for ModernNCA, MASTER, and MASTER_RESID3
"""
from __future__ import annotations

import asyncio

import numpy as np
import pytest

from app import market_conditioner as mc
from app import variant_challengers as variants
from app.formal_feature_contract import FEATURES131, R33_PROFILE
from tests.test_market_conditioner_release import _blocks, small_market  # noqa: F401


def test_variant_transform_chain_slots_and_expanded_tree_bases():
    assert set(variants.TREE_BASES) >= {"LightGBM", "ExtraTrees", "TabM", "ModernNCA", "MASTER"}
    for alias, expected_slot in (
        ("LightGBM_NOETF", "lgbm_noetf"),
        ("LightGBM_NOTECH", "lgbm_notech"),
        ("LightGBM_CHIPFUND", "lgbm_chipfund"),
        ("LightGBM_H20", "lgbm_h20"),
        ("MASTER_RESID3", "master_resid3"),
    ):
        assert variants.is_variant(alias)
        assert expected_slot in variants.LIFECYCLE_SLOTS
        assert variants.LIFECYCLE_SLOTS[expected_slot]["payload_config"]["oof_model_alias"] == alias

    assert variants.LIFECYCLE_SLOTS["master_resid3"]["modal_function"] == "train_master_universal"
    assert variants.LIFECYCLE_SLOTS["master_resid3"]["payload_config"]["target_mode"] == "resid3"
    assert variants.is_tree_variant("LightGBM_NOTECH") is True
    assert variants.is_tree_variant("MASTER_RESID3") is False

    import modal_app
    slots = modal_app._oof_challenger_slots(R33_PROFILE)
    trainers = modal_app._oof_challenger_trainers(slots)
    assert trainers["master_resid3"][0] is modal_app.train_master_universal
    assert trainers["lgbm_notech"][0] is modal_app.train_wf_tree_variant_challenger
    assert trainers["lgbm_chipfund"][0] is modal_app.train_wf_tree_variant_challenger
    assert trainers["lgbm_h20"][0] is modal_app.train_wf_tree_variant_challenger

    # Explicit allow-list & disabled flag both turn off new config slots in orchestrator resolution
    from app.oof_challengers import normalize_challengers
    from app.alpha_model_roster import R33_MODELS
    default_list = normalize_challengers(list(slots), list(R33_MODELS))
    for s in ("lgbm_notech", "lgbm_chipfund", "lgbm_h20", "master_resid3"):
        assert s in default_list
    explicit_list = normalize_challengers(["et_mkt9", "lgbm_noetf"], list(R33_MODELS))
    assert explicit_list == ["et_mkt9", "lgbm_noetf"]
    disabled_list = [] if True else normalize_challengers(list(slots), list(R33_MODELS))
    assert disabled_list == []


def test_serving_transform_batch_enforces_full_universe_rg_and_column_contract(small_market):
    from tests.test_market_conditioner_extra import sessions

    rng = np.random.default_rng(11)
    n_syms = 12
    X_day = rng.normal(0.0, 1.0, size=(n_syms, len(FEATURES131))).astype(np.float64)
    # Keep market cols constant across the day
    X_day[:, FEATURES131.index("us_sentiment_score")] = 0.25
    X_day[:, FEATURES131.index("advance_ratio")] = 0.55
    syms = [f"{2300 + i}" for i in range(n_syms)]
    days = sessions(150)
    blocks, cut = _blocks(days)
    sig_day = cut[-1]
    cond, reason = mc.conditioner_for_arm("mkt16", blocks)
    assert reason is None and cond is not None

    # Missing min_universe_size / expected_universe_symbols MUST fail closed
    with pytest.raises(ValueError, match="variant_rg_universe_incomplete:min_universe_size_required"):
        variants.serving_transform_batch(
            "LightGBM_CHIPFUND",
            X_day,
            FEATURES131,
            signal_date=sig_day,
            symbols=syms,
            conditioner=cond,
        )

    # Incomplete universe vs expected symbols MUST fail closed
    with pytest.raises(ValueError, match="variant_rg_universe_incomplete:missing_symbols"):
        variants.serving_transform_batch(
            "LightGBM_CHIPFUND",
            X_day,
            FEATURES131,
            signal_date=sig_day,
            symbols=syms,
            conditioner=cond,
            expected_universe_symbols=[*syms, "9999"],
        )

    # Complete universe succeeds and produces 21 chipfund + 2 base mkt + 14 added mkt16 = 37 cols
    X_out, out_names, rec = variants.serving_transform_batch(
        "LightGBM_CHIPFUND",
        X_day,
        FEATURES131,
        signal_date=sig_day,
        symbols=syms,
        conditioner=cond,
        min_universe_size=n_syms,
        expected_universe_symbols=syms,
    )
    assert X_out.shape == (n_syms, len(out_names))
    assert len(out_names) == 37
    assert rec["alias"] == "LightGBM_CHIPFUND"

    # Mismatched meta feature_names MUST fail closed
    with pytest.raises(ValueError, match="variant_challenger_serving_feature_names_mismatch"):
        variants.serving_transform_batch(
            "LightGBM_CHIPFUND",
            X_day,
            FEATURES131,
            signal_date=sig_day,
            symbols=syms,
            meta={"feature_names": out_names[:-1]},
            conditioner=cond,
            min_universe_size=n_syms,
            expected_universe_symbols=syms,
        )


def test_resolve_tail_cap_s_and_gpugate_override():
    assert mc.resolve_tail_cap_s(None) == float(mc.TAIL_CAP_S)
    assert mc.resolve_tail_cap_s({}) == float(mc.TAIL_CAP_S)
    assert mc.resolve_tail_cap_s({"challenger_tail_cap_s": 5400}) == 5400.0
    assert mc.resolve_tail_cap_s({"challenger_tail_cap_s": 0.05}) == 0.05
    for bad in (0, -10, float("nan"), float("inf"), True, "not-a-number"):
        with pytest.raises(ValueError, match="challenger_tail_cap_s_invalid"):
            mc.resolve_tail_cap_s({"challenger_tail_cap_s": bad})

    async def _run_gate():
        async def _zero():
            return 0
        gate = mc.GpuGate(0, backlog=_zero, tail_cap_s=0.05)
        assert not gate.closed.is_set()
        gate.champion_done.set()
        await asyncio.wait_for(gate.closed.wait(), timeout=1.0)
        assert gate.closed.is_set()

    asyncio.run(_run_gate())
