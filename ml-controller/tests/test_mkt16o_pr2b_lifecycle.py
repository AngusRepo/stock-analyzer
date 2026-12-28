"""Card #887 (#747 PR-2b) controller lifecycle, precheck, attestation, serving resolver,
and dynamic RW family m fail-closed tests (T16, T17, v1.2, v1.3, v1.4)."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

import routers.walk_forward as wf
from services import active8_release_model_profiles as profiles_mod
from services import active8_release_training_contract as contract_mod
from services import alpha_model_roster as roster
from services import model_serving_resolver as resolver
from services import r33_monthly_lifecycle as life
from services import r33_roster_selection as sel
from services.formal_feature_contract import R33_PROFILE

REPO_ROOT = Path(__file__).resolve().parents[2]
SIX_O_ALIASES = (
    "LightGBM_NOTECH_MKT16O",
    "LightGBM_CHIPFUND_MKT16O",
    "LightGBM_H20_MKT16O",
    "ModernNCA_MKT16O",
    "MASTER_MKT16O",
    "MASTER_RESID3_MKT16O",
)
SIX_P_CANDIDATES = (
    "LightGBM_NOTECH",
    "LightGBM_CHIPFUND",
    "LightGBM_H20",
    "ModernNCA",
    "MASTER",
    "MASTER_RESID3",
)


# ── T16 + v1.3 #1/#2: Exact-match refusal propagation & MASTER_PRECHECK_ALIASES ──────────────────


def test_t16_v13_exact_match_precheck_refusal_isolates_o_and_p_arms():
    """v1.3 #1 + T16:
    - ExtraTrees_MKT16O refused -> ALL 6 O variants refused, NONE of 6 P candidates refused.
    - ExtraTrees_MKT16 refused -> ONLY P mkt16 variants refused, NONE of 6 O variants refused
      (kills substring bug where 'market_block:mkt16' matched 'market_block:mkt16o').
    - Tail gap on MASTER_MKT16O / MASTER_RESID3_MKT16O -> refused directly even when ExtraTrees_MKT16O passes.
    """
    o_reason = "market_challenger_precheck_block_unavailable:official_flow:missing"
    p_reason = "market_challenger_precheck_block_unavailable:capture_extra:missing"
    tail_reason = "market_challenger_precheck_dates_uncovered:official_flow:end=2026-12-30"

    # Case 1: ExtraTrees_MKT16O refused, P OK -> all 6 O variants refused; all 6 P unaffected
    ref_o = life._effective_block_precheck_refusals({
        "ExtraTrees_MKT16": None,
        "ExtraTrees_MKT16O": o_reason,
        "MASTER": None,
        "MASTER_RESID3": None,
        "MASTER_MKT16O": None,
        "MASTER_RESID3_MKT16O": None,
    })
    assert ref_o["ExtraTrees_MKT16O"] == o_reason
    for alias in SIX_O_ALIASES:
        assert ref_o.get(alias) == o_reason, f"{alias} must inherit ExtraTrees_MKT16O refusal"
    for alias in SIX_P_CANDIDATES:
        assert alias not in ref_o, f"P candidate {alias} must NOT be refused when only ExtraTrees_MKT16O fails"
    assert "ExtraTrees_MKT16" not in ref_o
    assert "LightGBM_NOETF" not in ref_o

    # Case 2: ExtraTrees_MKT16 refused, O OK -> ONLY P mkt16 tree variants refused; ALL 6 O unaffected!
    ref_p = life._effective_block_precheck_refusals({
        "ExtraTrees_MKT16": p_reason,
        "ExtraTrees_MKT16O": None,
        "MASTER": None,
        "MASTER_RESID3": None,
        "MASTER_MKT16O": None,
        "MASTER_RESID3_MKT16O": None,
    })
    for alias in ("ExtraTrees_MKT16", "LightGBM_NOTECH", "LightGBM_CHIPFUND", "LightGBM_H20"):
        assert ref_p.get(alias) == p_reason
    for alias in SIX_O_ALIASES:
        assert alias not in ref_p, f"O variant {alias} must NOT match ExtraTrees_MKT16 refusal (exact match!)"
    assert "ExtraTrees_MKT16O" not in ref_p
    assert "MASTER" not in ref_p
    assert "MASTER_RESID3" not in ref_p

    # Case 3: Full-prep tail gap after `through` on MASTER_MKT16O / MASTER_RESID3_MKT16O
    ref_tail = life._effective_block_precheck_refusals({
        "ExtraTrees_MKT16": None,
        "ExtraTrees_MKT16O": None,
        "MASTER": None,
        "MASTER_RESID3": None,
        "MASTER_MKT16O": tail_reason,
        "MASTER_RESID3_MKT16O": tail_reason,
    })
    assert ref_tail == {"MASTER_MKT16O": tail_reason, "MASTER_RESID3_MKT16O": tail_reason}


def test_t16_v13_master_precheck_aliases_and_early_report_include_o_arms():
    assert life.MASTER_PRECHECK_ALIASES == (
        "MASTER", "MASTER_RESID3", "MASTER_MKT16O", "MASTER_RESID3_MKT16O",
    )
    manifest = {
        "prep_gcs_prefix": "universal/prep-jan",
        "prep_manifest": {
            "manifest_checksum": "a" * 64,
            "signal_date_min": "2021-08-18",
            "signal_date_max": "2026-12-30",
        },
    }
    tail_o = "market_challenger_precheck_dates_uncovered:official_flow:end=2026-12-30"
    rep = life._build_master_mkt16_early_report(
        manifest,
        through="2026-12-23",
        results={"MASTER": None, "MASTER_RESID3": None, "MASTER_MKT16O": tail_o, "MASTER_RESID3_MKT16O": tail_o},
    )
    assert rep["master_would_fail_closed"] is False
    assert rep["master_o_would_fail_closed"] is True
    assert rep["master_mkt16o_reason"] == tail_o
    assert rep["master_resid3_mkt16o_reason"] == tail_o


# ── T17: Roster byte-parity, release contract/attestation, serving resolver without changes ──────


def test_t17_roster_and_validation_policy_files_are_byte_identical():
    import re

    svc_roster = (REPO_ROOT / "ml-service/app/alpha_model_roster.py").read_bytes()
    ctl_roster = (REPO_ROOT / "ml-controller/services/alpha_model_roster.py").read_bytes()
    assert svc_roster == ctl_roster

    svc_pol = (REPO_ROOT / "ml-service/app/model_validation_policy.py").read_bytes()
    ctl_pol = (REPO_ROOT / "ml-controller/services/model_validation_policy.py").read_bytes()
    assert svc_pol == ctl_pol

    # TS <-> Python roster parity guard (closes PR #755 / #807 S2): worker/src/lib/alphaModelRoster.ts
    ts_text = (REPO_ROOT / "worker/src/lib/alphaModelRoster.ts").read_text(encoding="utf-8")
    m_ch = re.search(r"export const R33_CHALLENGER_ALPHA_MODELS\s*=\s*\[(.*?)\]", ts_text, re.DOTALL)
    assert m_ch is not None
    ts_challengers = tuple(re.findall(r"'([^']+)'", m_ch.group(1)))
    assert ts_challengers == roster.R33_CHALLENGER_MODELS

    m_add = re.search(r"export const R33_FAMILY_ADDITION_ALPHA_MODELS\s*=\s*\[(.*?)\]", ts_text, re.DOTALL)
    assert m_add is not None
    ts_additions = tuple(re.findall(r"'([^']+)'", m_add.group(1)))
    assert ts_additions == roster.R33_FAMILY_ADDITIONS


def _fake_deployment_epochs(aliases: tuple[str, ...]) -> dict[str, dict]:
    fold_vals = [3, 4, 4, 5, 6, 7, 9]
    return {
        alias: {
            "fold_values": list(fold_vals),
            "window_ids": list(range(7)),
            "metadata_sha256": [f"{i:064x}" for i in range(1, 8)],
            "epochs": 5,
        }
        for alias in aliases
    }


def test_t17_release_contract_attestation_and_serving_resolver_for_all_six_o_arms(monkeypatch):
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "c" * 40)
    models_with_nn = ["LightGBM", "ModernNCA", "MASTER", *SIX_O_ALIASES]
    nn_aliases = ("ModernNCA", "MASTER", "ModernNCA_MKT16O", "MASTER_MKT16O", "MASTER_RESID3_MKT16O")

    # Fail-closed (#892 F1): omitting deployment_epochs or any of the 3 NN O-arm aliases MUST fail closed
    with pytest.raises(ValueError, match="release_training_deployment_epochs_missing"):
        contract_mod.build_release_training_contract(
            run_date="2026-12-26",
            dataset_snapshot={"business_date": "2026-12-26", "snapshot_id": "s:2026-12-26"},
            producer_source_sha="c" * 40,
            model_profile_schema_version=R33_PROFILE,
            models=models_with_nn,
        )
    full_dep = _fake_deployment_epochs(nn_aliases)
    for drop_alias in ("ModernNCA_MKT16O", "MASTER_MKT16O", "MASTER_RESID3_MKT16O"):
        partial_dep = {k: v for k, v in full_dep.items() if k != drop_alias}
        with pytest.raises(ValueError, match=f"release_training_deployment_epochs_missing:{drop_alias}"):
            contract_mod.build_release_training_contract(
                run_date="2026-12-26",
                dataset_snapshot={"business_date": "2026-12-26", "snapshot_id": "s:2026-12-26"},
                producer_source_sha="c" * 40,
                model_profile_schema_version=R33_PROFILE,
                models=models_with_nn,
                deployment_epochs=partial_dep,
            )

    contract = contract_mod.build_release_training_contract(
        run_date="2026-12-26",
        dataset_snapshot={"business_date": "2026-12-26", "snapshot_id": "s:2026-12-26"},
        producer_source_sha="c" * 40,
        model_profile_schema_version=R33_PROFILE,
        models=models_with_nn,
        deployment_epochs=full_dep,
    )
    assert contract_mod.validate_release_training_contract(contract) is contract

    # Formal payload assembly injects fold_early_stop_epochs (ZERO full_fit_epochs) for all 3 NN O-arms,
    # and keeps LightGBM O-arms untouched (no fold_early_stop_epochs).
    for alias in ("ModernNCA_MKT16O", "MASTER_MKT16O", "MASTER_RESID3_MKT16O"):
        p = contract_mod.release_model_payload_from_contract(contract, alias)
        assert p["fold_early_stop_epochs"] == [3, 4, 4, 5, 6, 7, 9]
        assert "full_fit_epochs" not in p
    for alias in ("LightGBM_NOTECH_MKT16O", "LightGBM_CHIPFUND_MKT16O", "LightGBM_H20_MKT16O"):
        p = contract_mod.release_model_payload_from_contract(contract, alias)
        assert "fold_early_stop_epochs" not in p
        assert "full_fit_epochs" not in p

    ch_profiles = profiles_mod.challenger_profiles(schema_version=R33_PROFILE)
    for alias in SIX_O_ALIASES:
        req_cfg = ch_profiles[alias]["required_effective_config"]
        att = contract_mod.build_model_training_config_attestation(
            contract=contract, model_name=alias, effective_config=req_cfg,
        )
        assert contract_mod.validate_model_training_config_attestation(att, expected_model_name=alias) is att

    # Serving resolver structural checks pass for all 6 O-arms without touching model_serving_resolver.py
    from services.evidence_contracts import LABEL_SCHEMA_VERSION

    for alias in SIX_O_ALIASES:
        family, variant = roster.R33_VARIANT_CHALLENGER_BASE[alias]
        transform = profiles_mod.VARIANT_DATA_TRANSFORMS[variant]
        ext = resolver.ARTIFACT_EXTENSIONS[alias]
        meta = {
            "model_name": alias,
            "target_semantic_version": LABEL_SCHEMA_VERSION,
            "variant_challenger": {
                "schema_version": profiles_mod.VARIANT_ARTIFACT_SCHEMA,
                "alias": alias,
                "base_model": family,
                "variant": variant,
                "data_transform": transform,
                "receipt": {"transform": transform, "rows_out": 500},
            },
        }
        if family == "ModernNCA":
            meta.update(
                artifact_schema=profiles_mod.MODERNNCA_ARTIFACT_SCHEMA,
                input_contract_version=profiles_mod.MODERNNCA_INPUT_CONTRACT,
                transform_config={"use_rg": True, "pool_contract_sha256": "1" * 64, "market_arm": "mkt16o"},
                bank_sha256="2" * 64,
                n_seeds=3,
            )
        elif family == "MASTER":
            meta.update(
                artifact_schema=profiles_mod.MASTER_ARTIFACT_SCHEMA,
                input_contract_version=profiles_mod.MASTER_INPUT_CONTRACT,
                channels=[f"ch{i}" for i in range(28)],
                seq_len=20,
                gate_mode="mkt16o",
                target="resid3" if "resid3" in variant else "5d",
                n_seeds=3,
            )
        artifact = {
            "model_name": alias,
            "version": "v1",
            "candidate_type": "oof_full_fit_release",
            "artifact_path": f"universal/{alias.lower()}/v1.{ext}",
            "checksum": "sha256:" + "a" * 64,
            "metadata": meta,
        }
        assert resolver._artifact_structure_block_reason(artifact, model_name=alias, artifact_role="direct_alpha") is None


# ── v1.2 + v1.3 #4 + v1.4: Dynamic RW family m fail-closed tests ─────────────────────────────────


def _synthetic_rw_oof_for_candidates(candidates: tuple[str, ...]):
    rng = np.random.default_rng(20261222)
    n_days = 12
    n_syms = 12
    dates = [f"2026-09-{d + 1:02d}" for d in range(n_days)]
    syms = [f"{2300 + i}" for i in range(n_syms)]
    folds = [f"w{i}" for i in range(3)]
    pool_by_date = {day: set(syms) for day in dates}

    rows = []
    attestations = {}
    for m_idx, model in enumerate(candidates):
        attestations[model] = {
            f"w{fi}": {"test_start": dates[fi * 4], "train_label_known_max": "2026-08-01", "status": "ready"}
            for fi in range(3)
        }
        for d_idx, day in enumerate(dates):
            fid = f"w{d_idx // 4}"
            y = np.linspace(-0.05, 0.05, n_syms)
            scores = y + rng.normal(0.0, 0.01 + 0.0005 * m_idx, size=n_syms)
            for sym, sc, tgt in zip(syms, scores, y):
                rows.append({
                    "prediction_date": day,
                    "symbol": sym,
                    "market_segment": "LISTED",
                    "model_name": model,
                    "raw_score": float(sc),
                    "target_return": float(tgt),
                    "label_known_date": "2026-10-01",
                    "fold_id": fid,
                    "entry_limit_up": False,
                })
    return pl.DataFrame(rows), pool_by_date, attestations, folds


def test_v12_v13_v14_rw_family_m_reads_live_roster_dynamically_and_fails_closed_if_o_missing(monkeypatch):
    """v1.2 + v1.3 #4 + v1.4:
    1. J gate RW family size m dynamically equals len(R33_CANDIDATE_MODELS) (never hardcoded 29,
       so #805 stacking cleanly advances m -> 30 without breaking). Every O-arm is included.
    2. Dropping any O-arm fails closed (in_rw_family=False, no_oof, rw_family_size < live m).
    3. Explicit R33_OOF_CHALLENGER_MODELS omitting any O-arm is detected fail-closed; unset defaults
       to full active R33_CHALLENGER_SLOTS (including all O-arm slots).
    4. Colab verifier default challenger resolution (when oof_request omits challenger_models or sets [])
       dynamically resolves all len(R33_CHALLENGER_MODELS) challengers including all O-arms.
    """
    live_candidates = tuple(roster.R33_CANDIDATE_MODELS)
    live_m = len(live_candidates)
    o_arms = tuple(m for m in roster.R33_CHALLENGER_MODELS if m.endswith(("_MKT16O", "_MKT18O")))
    assert len(o_arms) == 8  # 2 from PR-2a + 6 from PR-2b
    assert live_m == len(roster.R33_MODELS) + len(roster.R33_CHALLENGER_MODELS)

    # 1. Full live roster -> RW family contains all live_m candidates including all 8 O-arms
    oof, pool_by_date, attest, folds = _synthetic_rw_oof_for_candidates(live_candidates)
    _sel_models, gate_info = sel.per_model_gate(
        oof=oof,
        pool_by_date=pool_by_date,
        attestations=attest,
        candidates=live_candidates,
        folds=folds,
        rng=np.random.default_rng(7),
    )
    assert len(gate_info["rw_family"]) == live_m
    assert set(o_arms) <= set(gate_info["rw_family"])
    for o_arm in o_arms:
        row = gate_info["models"][o_arm]
        assert row["signal"]["in_rw_family"] is True
        assert row["signal"]["rw_family_size"] == live_m

    # 2. Fail-closed mutation: dropping one O-arm (ModernNCA_MKT16O) drops rw_family_size below live_m
    missing_o = "ModernNCA_MKT16O"
    oof_dropped = oof.filter(pl.col("model_name") != missing_o)
    _sel_drop, gate_drop = sel.per_model_gate(
        oof=oof_dropped,
        pool_by_date=pool_by_date,
        attestations=attest,
        candidates=live_candidates,
        folds=folds,
        rng=np.random.default_rng(7),
    )
    assert len(gate_drop["rw_family"]) == live_m - 1 < live_m
    assert gate_drop["models"][missing_o]["first_failed_gate"] == "no_oof"
    assert gate_drop["models"][missing_o]["signal"]["in_rw_family"] is False

    # 3. Explicit R33_OOF_CHALLENGER_MODELS omitting O-arm slots vs full roster
    active_slots = [s for s in roster.R33_CHALLENGER_SLOTS if s not in roster.R33_RETIRED_CHALLENGER_SLOTS]
    o_slots = [s for s, alias in roster.R33_CHALLENGER_SLOTS.items() if alias in o_arms]
    assert len(o_slots) == 8

    # Explicit list missing O-arm slots -> fail-closed completeness check detects missing O-arms
    p_only_slots = [s for s in active_slots if s not in o_slots]
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", ",".join(p_only_slots))
    configured = set(wf._r33_challenger_models())
    missing_o_slots = set(o_slots) - configured
    assert missing_o_slots == set(o_slots) and len(missing_o_slots) == 8

    # Explicit full active list -> covers all live slots (including all 8 O-arms)
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", ",".join(active_slots))
    assert set(wf._r33_challenger_models()) == set(active_slots)
    assert set(o_slots) <= set(wf._r33_challenger_models())

    # Unset -> empty list (Modal/Colab default = all active slots from live roster)
    monkeypatch.delenv("R33_OOF_CHALLENGER_MODELS", raising=False)
    assert wf._r33_challenger_models() == []

    # 4. Colab oof_verifier default challenger resolution (omitted or [] -> all live active challengers)
    # Verify via oof_verifier's live roster binding + Modal default slot discovery (both read R33_CHALLENGER_SLOTS).
    active_r33_challengers = tuple(
        sorted(
            name
            for slot, name in roster.R33_CHALLENGER_SLOTS.items()
            if slot not in roster.R33_RETIRED_CHALLENGER_SLOTS
        )
    )
    assert len(active_r33_challengers) == len(roster.R33_CHALLENGER_MODELS)
    assert set(o_arms) <= set(active_r33_challengers)
    assert len(roster.R33_MODELS) + len(active_r33_challengers) == live_m
    oof_verifier_src = (REPO_ROOT / "scripts/r33_colab/verify_publish/oof_verifier.py").read_text(encoding="utf-8")
    assert "for slot, name in R33_CHALLENGER_SLOTS.items()" in oof_verifier_src
    assert "req_challengers = active_r33_challengers" in oof_verifier_src
