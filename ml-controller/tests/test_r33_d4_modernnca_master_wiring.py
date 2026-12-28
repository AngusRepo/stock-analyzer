"""Card #713-D4 (#722) controller wiring tests:
- Byte-for-byte parity between ml-controller and ml-service alpha_model_roster.py
- ModernNCA & MASTER formal families + 4 R33_COHORT_MODEL_SETS combinations
- Mode (b) variant config slots (LightGBM_NOTECH/CHIPFUND/H20, MASTER_RESID3)
- Metadata blockers, registry blockers, serving resolver blockers, daily pipeline closure
- R33_OOF_CHALLENGER_MODELS & R33_OOF_CHALLENGERS_DISABLED=1 disabling config slots
"""
from __future__ import annotations

from pathlib import Path
import copy

import pytest

import routers.walk_forward as wf
from services import active8_release_model_profiles as profiles_owner
from services.active8_release_model_profiles import (
    challenger_profiles,
    market_challenger_metadata_blocker,
    master_metadata_blocker,
    model_profiles,
    modernnca_metadata_blocker,
    validate_profiles,
)
from services.active8_release_training_contract import (
    RELEASE_ARTIFACT_LIFECYCLE_TARGETS,
    release_execution_scope,
    release_roster,
)
from services.alpha_model_roster import (
    R33_CHALLENGER_SLOTS,
    R33_COHORT_MODEL_SETS,
    R33_EIGHT_FAMILY_MODELS,
    R33_FAMILY_ADDITIONS,
    R33_MODELS,
    R33_SEVEN_FAMILY_MODELS,
    SERVABLE_MODELS,
    model_order,
)
from services.formal_feature_contract import R33_PROFILE


def _modernnca_meta(**override):
    meta = {
        "artifact_schema": "torch_modernnca_v1",
        "model_name": "ModernNCA",
        "input_contract_version": "modernnca-tabular-bank-v1",
        "transform_config": {"use_rg": True, "pool_contract_sha256": "a" * 64},
        "bank_sha256": "b" * 64,
        "n_seeds": 3,
    }
    meta.update(override)
    return meta


def _master_meta(model_name: str = "MASTER", target: str = "5d", **override):
    meta = {
        "artifact_schema": "torch_master_v1",
        "model_name": model_name,
        "input_contract_version": "master-panel28-t20-v1",
        "channels": [f"c{i}" for i in range(28)],
        "seq_len": 20,
        "gate_mode": "mkt16",
        "target": target,
        "n_seeds": 3,
    }
    meta.update(override)
    return meta


def test_controller_and_ml_service_alpha_model_roster_are_byte_identical():
    root = Path(__file__).resolve().parents[2]
    ctl = (root / "ml-controller" / "services" / "alpha_model_roster.py").read_bytes()
    svc = (root / "ml-service" / "app" / "alpha_model_roster.py").read_bytes()
    assert ctl == svc


def test_r33_cohort_model_sets_covers_all_four_modernnca_master_combinations():
    assert R33_FAMILY_ADDITIONS == ("ALSTM", "ModernNCA", "MASTER")
    combos = [
        R33_EIGHT_FAMILY_MODELS,
        (*R33_EIGHT_FAMILY_MODELS, "ModernNCA"),
        (*R33_EIGHT_FAMILY_MODELS, "MASTER"),
        (*R33_EIGHT_FAMILY_MODELS, "ModernNCA", "MASTER"),
    ]
    for combo in combos:
        assert combo in R33_COHORT_MODEL_SETS
        assert model_order(set(combo), complete=True) == combo
        subset_profiles = {k: model_profiles(schema_version=R33_PROFILE)[k] for k in combo}
        assert validate_profiles(subset_profiles, schema_version=R33_PROFILE) is subset_profiles


def test_modernnca_and_master_profiles_and_artifact_lifecycle_scope():
    full = model_profiles(schema_version=R33_PROFILE)
    assert full["ModernNCA"]["payload_config"]["early_stop"] == 4
    assert full["ModernNCA"]["payload_config"]["max_epochs"] == 12
    assert full["ModernNCA"]["payload_config"]["use_bf16"] is False
    assert full["MASTER"]["payload_config"]["early_stop"] == 5
    assert full["MASTER"]["payload_config"]["max_epochs"] == 25
    assert full["MASTER"]["payload_config"]["gate_mode"] == "mkt16"
    assert full["MASTER"]["payload_config"]["target_mode"] == "5d"

    order = release_roster(full, ["LightGBM", "ModernNCA", "MASTER", "LightGBM_NOTECH", "MASTER_RESID3"],
                           challengers=challenger_profiles(schema_version=R33_PROFILE))
    assert order == ("LightGBM", "ModernNCA", "MASTER", "LightGBM_NOTECH", "MASTER_RESID3")
    _groups, targets = release_execution_scope(order)
    assert "ModernNCA" in targets and "MASTER" in targets
    assert set(targets) <= set(RELEASE_ARTIFACT_LIFECYCLE_TARGETS)


def test_modernnca_and_master_metadata_contracts_and_serving_resolver_guards():
    from services import model_serving_resolver as resolver

    assert modernnca_metadata_blocker(_modernnca_meta()) is None
    assert modernnca_metadata_blocker(_modernnca_meta(bank_sha256="short")) == "bank_binding"
    assert modernnca_metadata_blocker(_modernnca_meta(transform_config={})) == "transform_config"
    # Kills mutation C3: pool_contract_sha256 length != 64 MUST fail closed
    assert modernnca_metadata_blocker(
        _modernnca_meta(transform_config={"use_rg": True, "pool_contract_sha256": "short"})
    ) == "transform_config"
    assert modernnca_metadata_blocker(
        _modernnca_meta(transform_config={"use_rg": True, "pool_contract_sha256": ""})
    ) == "transform_config"

    assert master_metadata_blocker(_master_meta()) is None
    assert master_metadata_blocker(_master_meta(channels=["c0"] * 27)) == "channel_contract"
    assert master_metadata_blocker(_master_meta(gate_mode="bad")) == "config_contract"
    # CR r3 Should 3: strict alias -> (gate_mode, target) binding
    assert master_metadata_blocker(_master_meta(gate_mode="none")) == "config_contract"
    assert master_metadata_blocker(_master_meta(target="resid3")) == "config_contract"
    assert master_metadata_blocker(_master_meta(model_name="MASTER_RESID3", target="5d"), expected_model_name="MASTER_RESID3") == "config_contract"
    assert master_metadata_blocker(_master_meta(model_name="MASTER_RESID3", gate_mode="none", target="resid3"), expected_model_name="MASTER_RESID3") == "config_contract"

    resid3_meta = _master_meta(
        model_name="MASTER_RESID3",
        target="resid3",
        variant_challenger={
            "schema_version": profiles_owner.VARIANT_ARTIFACT_SCHEMA,
            "alias": "MASTER_RESID3",
            "base_model": "MASTER",
            "variant": "resid3",
            "data_transform": "label_resid3",
            "receipt": {"transform": "label_resid3", "rows_out": 100},
        },
    )
    assert market_challenger_metadata_blocker("MASTER_RESID3", resid3_meta) is None
    bad_resid3 = copy.deepcopy(resid3_meta)
    bad_resid3["channels"] = ["c0"] * 10
    assert market_challenger_metadata_blocker("MASTER_RESID3", bad_resid3) == "master_channel_contract"

    for model_name, meta in (("ModernNCA", _modernnca_meta()), ("MASTER", _master_meta())):
        art = {
            "artifact_path": f"universal/{model_name.lower()}/v1.pt",
            "checksum": "sha256:" + "a" * 64,
            "candidate_type": "oof_full_fit_release",
            "metadata": {**meta, "target_semantic_version": resolver.LABEL_SCHEMA_VERSION},
        }
        assert resolver._artifact_structure_block_reason(art, model_name=model_name, artifact_role="active") is None
        bad_ext = {**art, "artifact_path": f"universal/{model_name.lower()}/v1.zip"}
        assert resolver._artifact_structure_block_reason(bad_ext, model_name=model_name, artifact_role="active") \
            == "artifact_extension_zip_expected_pt"


def test_daily_bundle_closure_enforces_modernnca_master_and_master_resid3():
    import test_pipeline_modal_prediction_callback_fail_closed as base
    from graphs import daily_pipeline_v2 as pipeline

    for model_name, raw_key in (
        ("ModernNCA", "modernnca_raw"),
        ("MASTER", "master_raw"),
        ("MASTER_RESID3", "master_resid3_raw"),
    ):
        state = base._state()
        state["pipeline_modal_serving_context"]["model_status"][model_name] = "active"
        bundle = base._bundle()
        bundle[raw_key] = {
            "results": [
                {"symbol": "2330", "raw_score": 0.2, "rank_score": 0.75},
                {"symbol": "2317", "raw_score": -0.2, "rank_score": 0.25},
            ]
        }
        got = pipeline._validate_pipeline_modal_feature_bundle_before_writes(state, bundle)
        assert model_name in got["required_runtime_models"]
        assert got["runtime_model_closure"][model_name]["expected_count"] == 2
        bundle[raw_key]["results"].pop()
        with pytest.raises(RuntimeError, match=f"pipeline_modal_{model_name.lower()}_closure_failed"):
            pipeline._validate_pipeline_modal_feature_bundle_before_writes(state, bundle)


def test_oof_challenger_env_controls_disable_new_config_slots(monkeypatch):
    """D4 acceptance: both R33_OOF_CHALLENGER_MODELS allow-list and R33_OOF_CHALLENGERS_DISABLED=1
    can turn off new config slots (lgbm_notech, lgbm_chipfund, lgbm_h20, master_resid3)."""
    for slot in ("lgbm_notech", "lgbm_chipfund", "lgbm_h20", "master_resid3"):
        assert slot in R33_CHALLENGER_SLOTS
        assert R33_CHALLENGER_SLOTS[slot] in SERVABLE_MODELS

    monkeypatch.delenv("R33_OOF_CHALLENGERS_DISABLED", raising=False)
    monkeypatch.delenv("R33_OOF_CHALLENGER_MODELS", raising=False)
    assert wf._r33_challengers_disabled() is False
    assert wf._r33_challenger_models() == []

    # Explicit allow-list turns off the new config slots while keeping chosen ones.
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", "et_mkt9,lgbm_noetf")
    override = wf._r33_challenger_models()
    assert override == ["et_mkt9", "lgbm_noetf"]
    for slot in ("lgbm_notech", "lgbm_chipfund", "lgbm_h20", "master_resid3"):
        assert slot not in override

    # Master disable flag turns off all config slots.
    monkeypatch.setenv("R33_OOF_CHALLENGERS_DISABLED", "1")
    monkeypatch.delenv("R33_OOF_CHALLENGER_MODELS", raising=False)
    assert wf._r33_challengers_disabled() is True
    assert wf._r33_challenger_models() == []


def test_controller_and_ml_service_variant_transform_tables_match(monkeypatch):
    """CR r1 Must-Fix 4 + CR r2 Must-Fix 2 (kills mutation C8): lock VARIANT_DATA_TRANSFORMS == VARIANT_TRANSFORMS."""
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "ml-service"))
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "b" * 40)
    from app import variant_challengers as svc_variants

    assert profiles_owner.VARIANT_DATA_TRANSFORMS == svc_variants.VARIANT_TRANSFORMS


def test_controller_variant_feature_counts_match_ml_service_and_release_attestation(monkeypatch):
    """Card #890 / SPEC §4 F0: pin VARIANT_FEATURE_COUNTS == ml-service expected_feature_names length."""
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "ml-service"))
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "b" * 40)
    from app import variant_challengers as svc_variants
    from services.active8_release_training_contract import (
        build_model_training_config_attestation,
        build_release_training_contract,
        validate_model_training_config_attestation,
    )
    from services.alpha_model_roster import R33_VARIANT_CHALLENGER_BASE

    expected_counts = {
        variant: len(svc_variants.expected_feature_names(alias))
        for alias, (family, variant) in R33_VARIANT_CHALLENGER_BASE.items()
        if family in ("LightGBM", "ExtraTrees")
    }
    assert profiles_owner.VARIANT_FEATURE_COUNTS == expected_counts
    assert profiles_owner.VARIANT_FEATURE_COUNTS == {
        "noetf": 131,
        "notech": 54,
        "chipfund": 37,
        "h20": 145,
        "notech_mkt16o": 54,
        "chipfund_mkt16o": 37,
        "h20_mkt16o": 145,
        "noetf_crash": 132,
    }

    profiles = challenger_profiles(schema_version=R33_PROFILE)
    for alias, (family, variant) in R33_VARIANT_CHALLENGER_BASE.items():
        if family in ("LightGBM", "ExtraTrees"):
            assert profiles[alias]["required_effective_config"]["feature_count"] == expected_counts[variant]
        else:
            assert "feature_count" not in profiles[alias]["required_effective_config"]

    contract = build_release_training_contract(
        run_date="2026-12-22",
        dataset_snapshot={"business_date": "2026-12-22", "snapshot_id": "s:2026-12-22"},
        producer_source_sha="b" * 40,
        model_profile_schema_version=R33_PROFILE,
        models=["LightGBM", "LightGBM_NOETF", "LightGBM_NOTECH", "LightGBM_CHIPFUND", "LightGBM_H20", "LightGBM_NOETF_CRASH"],
    )
    for alias in ("LightGBM_NOETF", "LightGBM_NOTECH", "LightGBM_CHIPFUND", "LightGBM_H20", "LightGBM_NOETF_CRASH"):
        req_cfg = profiles[alias]["required_effective_config"]
        att = build_model_training_config_attestation(contract=contract, model_name=alias, effective_config=req_cfg)
        assert validate_model_training_config_attestation(att, expected_model_name=alias) is att
        with pytest.raises(ValueError, match="release_model_profile_value_mismatch"):
            build_model_training_config_attestation(
                contract=contract,
                model_name=alias,
                effective_config={**req_cfg, "feature_count": req_cfg["feature_count"] + 1},
            )


def test_paired_nav_atomic_dispatch_rejects_tampered_modernnca_master_outputs(monkeypatch):
    """CR r1 Suggestion 1 (kills mutation C7): formal result immutability covers modernnca/master/master_resid3."""
    import asyncio
    from services import paired_nav_atomic_dispatch as pad
    from services.paired_nav_journal import digest

    syms = ["2330", "2317"]
    payloads = [{"symbol": s, "stock_id": i + 1} for i, s in enumerate(syms)]
    formal_inputs = {"symbols": syms, "payloads": payloads, "sequence_series": []}
    formal_key = digest(formal_inputs)
    packet = {
        "schema_version": "paired-nav-atomic-slates-v2",
        "source_checksum": "s" * 64,
        "contrasts": [],
        "holding_evaluations": [],
        "slates": {formal_key: {"ref": "formal"}},
    }
    packet["packet_checksum"] = digest(packet)
    dispatch = {
        "schema_version": "paired-nav-atomic-dispatch-v1",
        "signal_date": "2026-10-01",
        "serving_manifest_digest": "m" * 64,
        "request": packet,
        "unavailable": {},
    }
    dispatch["dispatch_checksum"] = digest(dispatch)
    monkeypatch.setattr(pad, "read_frozen_sequence_inputs", lambda *a, **k: ([], {}))
    monkeypatch.setattr(pad, "prepare_atomic_request", lambda *a, **k: dispatch)
    monkeypatch.setattr(pad, "load_inputs", lambda ref, scope: copy.deepcopy(formal_inputs))

    base_bundle = {
        "run_id": "run-1",
        "run_date": "2026-10-01",
        "state_gcs_uri": "gs://b/state.json",
        "n_input": len(syms),
        "predict_batch_v2_results": [{"symbol": s, "rank_scores": {"LightGBM": 0.5}} for s in syms],
        "gnn_graphsage_raw": None,
        "dlinear_raw": None,
        "patchtst_raw": None,
        "itransformer_raw": None,
        "alstm_raw": None,
        "modernnca_raw": {"results": [{"symbol": s, "raw_score": 0.1} for s in syms]},
        "master_raw": {"results": [{"symbol": s, "raw_score": 0.2} for s in syms]},
        "master_resid3_raw": {"results": [{"symbol": s, "raw_score": 0.3} for s in syms]},
        "active8_sequence_shadow_raw": None,
    }

    async def _noop_merge(child):
        return {"predictions": {s: {} for s in syms}}

    # Unmodified formal bundle succeeds
    def _run_with(tampered_field: str | None):
        parent = copy.deepcopy(base_bundle)
        child_bundle = copy.deepcopy(base_bundle)
        if tampered_field is not None:
            child_bundle[tampered_field] = {"results": [{"symbol": s, "raw_score": 9.9} for s in syms]}
        parent["paired_nav_atomic_inference"] = {
            "schema_version": "paired-nav-atomic-inference-v2",
            "request_checksum": packet["packet_checksum"],
            "source_checksum": packet["source_checksum"],
            "contrasts": [],
            "holding_evaluations": [],
            "production_effect": False,
            "promotion_allowed": False,
            "nav_maturity_credit": 0,
            "status": "complete",
            "slates": {
                formal_key: {
                    "status": "complete",
                    "symbols": list(syms),
                    "result": child_bundle,
                }
            },
        }
        st = {
            "run_date": "2026-10-01",
            "producer_run_id": "run-1",
            "payloads": copy.deepcopy(payloads),
            "pipeline_sequence_observations": {},
            "pipeline_modal_serving_context": {"serving_manifest_digest": "m" * 64},
            "pipeline_modal_sequence_input_contract": {"by_model": {}, "shadow_by_model": {}},
            "paired_nav_atomic_dispatch": dispatch,
            "modal_prediction_bundle": parent,
        }
        return asyncio.run(
            pad.consume_atomic_results(
                st,
                {"predictions": {s: {} for s in syms}},
                validate=lambda c, b: None,
                merge=_noop_merge,
            )
        )

    assert _run_with(None)["slates"][formal_key]["status"] == "ready"
    for field_name in ("modernnca_raw", "master_raw", "master_resid3_raw"):
        slate_out = _run_with(field_name)["slates"][formal_key]
        assert slate_out["status"] != "ready", f"{field_name} tamper was not rejected: {slate_out}"
        assert "paired_nav_atomic_callback_formal_result_changed" in str(slate_out)


def test_release_training_contract_and_ml_service_attestation_e2e_modernnca_master_resid3(monkeypatch):
    """CR r3 Must-Fix 1 (spec-layer contract check): real controller `build_release_training_contract` +
    real ml-service `build_model_training_config_attestation` MUST pass for ModernNCA, MASTER, and MASTER_RESID3.
    Note: this controller test verifies the contract/attestation spec shape without executing PyTorch trainers;
    full trainer execution (`train_master_universal` -> attestation -> `master_metadata_blocker`) is tested in
    `ml-service/tests/test_r33_d4_wiring.py::test_train_master_universal_fold_and_release_full_fit_attestation_e2e`."""
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "ml-service"))
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "b" * 40)
    from services.active8_release_training_contract import (
        build_release_training_contract,
        release_model_payload_from_contract,
    )
    from app import master_family, modernnca_family, variant_challengers
    from app.training_policy import build_model_training_config_attestation

    snapshot = {
        "business_date": "2026-12-19",
        "snapshot_id": "snap-20261219",
        "prep_manifest_checksum": "a" * 64,
    }
    fold_vals = [3, 4, 4, 5, 6, 7, 9]
    dep_epochs = {
        alias: {
            "fold_values": list(fold_vals),
            "window_ids": list(range(7)),
            "metadata_sha256": [f"{i:064x}" for i in range(1, 8)],
            "epochs": 5,
        }
        for alias in ("ModernNCA", "MASTER", "MASTER_RESID3")
    }
    contract = build_release_training_contract(
        run_date="2026-12-19",
        dataset_snapshot=snapshot,
        producer_source_sha="b" * 40,
        model_profile_schema_version=R33_PROFILE,
        models=["LightGBM", "ModernNCA", "MASTER", "MASTER_RESID3"],
        deployment_epochs=dep_epochs,
    )
    repro = {**profiles_owner._CUDA_REPRODUCIBILITY, "seed": 42}
    target_sem = profiles_owner.TARGET_SEMANTIC

    # 1. ModernNCA release full-fit attestation (payload assembled formally from contract)
    nca_model_payload = release_model_payload_from_contract(contract, "ModernNCA")
    assert nca_model_payload["fold_early_stop_epochs"] == fold_vals
    assert "full_fit_epochs" not in nca_model_payload
    nca_payload = {
        "release_training_contract": contract,
        "dataset_snapshot": snapshot,
        **nca_model_payload,
    }
    nca_cfg = {
        **modernnca_family.DEFAULT_CONFIG,
        **{k: nca_payload[k] for k in ("max_epochs", "early_stop", "n_seeds", "full_fit_epochs", "use_bf16") if nca_payload.get(k) is not None},
    }
    nca_att = build_model_training_config_attestation(
        "ModernNCA",
        nca_payload,
        {
            **nca_cfg,
            "window_id": 0,
            "device": "cuda",
            "reproducibility": repro,
            "input_contract_version": modernnca_family.INPUT_CONTRACT_VERSION,
            "transform_config": {"use_rg": True, "pool_contract_sha256": "c" * 64},
            "validation_split": None,
            "target_semantic_version": target_sem,
        },
    )
    assert nca_att["model_name"] == "ModernNCA"

    # 2. MASTER release full-fit attestation (c_in single canonical key, use_bf16=False)
    m_model_payload = release_model_payload_from_contract(contract, "MASTER")
    assert m_model_payload["fold_early_stop_epochs"] == fold_vals
    assert "full_fit_epochs" not in m_model_payload
    m_payload = {
        "release_training_contract": contract,
        "dataset_snapshot": snapshot,
        **m_model_payload,
    }
    m_cfg = {
        **master_family.DEFAULT_CONFIG,
        "gate_mode": m_payload["gate_mode"],
        "target": m_payload["target_mode"],
        "use_bf16": bool(m_payload.get("use_bf16", False)),
        **{k: m_payload[k] for k in ("max_epochs", "early_stop", "n_seeds", "full_fit_epochs", "use_bf16") if m_payload.get(k) is not None},
    }
    m_att = build_model_training_config_attestation(
        "MASTER",
        m_payload,
        {
            **m_cfg,
            "window_id": 0,
            "device": "cuda",
            "reproducibility": repro,
            "input_contract_version": master_family.INPUT_CONTRACT_VERSION,
            "gate_mode": "mkt16",
            "target": "5d",
            "validation_split": None,
            "target_semantic_version": target_sem,
        },
    )
    assert m_att["model_name"] == "MASTER"

    # 3. MASTER_RESID3 release full-fit attestation via variant_challengers.release_request
    mr3_profile = contract["challenger_profiles"]["MASTER_RESID3"]
    assert mr3_profile["payload_config"]["target_mode"] == "resid3"
    assert mr3_profile["required_effective_config"]["target"] == "resid3"
    assert mr3_profile["required_effective_config"]["data_transform"] == "label_resid3"
    mr3_model_payload = release_model_payload_from_contract(contract, "MASTER_RESID3")
    assert mr3_model_payload["fold_early_stop_epochs"] == fold_vals
    assert "full_fit_epochs" not in mr3_model_payload
    mr3_payload = variant_challengers.release_request(
        {"release_training_contract": contract, "dataset_snapshot": snapshot},
        "MASTER_RESID3",
        mr3_model_payload,
    )
    mr3_cfg = {
        **master_family.DEFAULT_CONFIG,
        "gate_mode": mr3_payload["gate_mode"],
        "target": mr3_payload["target_mode"],
        "use_bf16": bool(mr3_payload.get("use_bf16", False)),
        **{k: mr3_payload[k] for k in ("max_epochs", "early_stop", "n_seeds", "full_fit_epochs", "use_bf16") if mr3_payload.get(k) is not None},
    }
    mr3_att = build_model_training_config_attestation(
        "MASTER_RESID3",
        mr3_payload,
        {
            **mr3_cfg,
            "window_id": 0,
            "device": "cuda",
            "reproducibility": repro,
            "input_contract_version": master_family.INPUT_CONTRACT_VERSION,
            "gate_mode": mr3_payload["gate_mode"],
            "target": mr3_payload["target_mode"],
            "data_transform": variant_challengers.VARIANT_TRANSFORMS[mr3_payload["data_variant"]],
            "validation_split": None,
            "target_semantic_version": target_sem,
        },
    )
    assert mr3_att["model_name"] == "MASTER_RESID3"

    # Negative check: feeding target="5d" into MASTER_RESID3 attestation MUST fail closed
    with pytest.raises(ValueError, match="release_model_profile_value_mismatch:effective_config.target"):
        build_model_training_config_attestation(
            "MASTER_RESID3",
            mr3_payload,
            {
                **mr3_cfg,
                "window_id": 0,
                "device": "cuda",
                "reproducibility": repro,
                "input_contract_version": master_family.INPUT_CONTRACT_VERSION,
                "gate_mode": "mkt16",
                "target": "5d",
                "data_transform": "label_resid3",
                "validation_split": None,
                "target_semantic_version": target_sem,
            },
        )
