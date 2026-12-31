"""Card #1050: Controller profile, contract attestation (new + legacy 1-of-2),
registry gnn_metadata_blocker, and equivalence table tests.
"""

from __future__ import annotations

import copy
import json
import sys
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "ml-controller") not in sys.path:
    sys.path.insert(0, str(ROOT / "ml-controller"))

from services import model_artifact_registry as registry  # noqa: E402
from services.active8_release_model_profiles import (  # noqa: E402
    GNN_ARTIFACT_SCHEMA_V1,
    GNN_ARTIFACT_SCHEMA_V2,
    GNN_N_SEEDS,
    R33_PROFILE,
    accepted_model_profiles_for_attestation,
    checksum as profile_checksum,
    gnn_metadata_blocker,
    is_legacy_r33_gnn_attestation,
    model_profile,
)
from services.active8_release_training_contract import (  # noqa: E402
    _checksum,
    build_model_training_config_attestation,
    build_release_training_contract,
    validate_model_training_config_attestation,
    validate_release_artifact_receipts,
)

SOURCE_SHA = "a" * 40


def _valid_gnn_v2_metadata(**overrides: Any) -> dict[str, Any]:
    seeds = list(overrides.pop("seeds", [42, 1042, 2042]))
    n_seeds = overrides.pop("n_seeds", 3)
    meta: dict[str, Any] = {
        "artifact_schema": GNN_ARTIFACT_SCHEMA_V2,
        "model_name": "GNN",
        "n_seeds": n_seeds,
        "seeds": seeds,
        "training_params": {
            "seed": seeds[0] if seeds else 42,
            "n_seeds": n_seeds,
            "seeds": seeds,
        },
        "seed_ensemble": {
            "n_seeds": n_seeds,
            "seeds": seeds,
            "aggregation": "mean_raw",
            "per_seed_cross_sectional_std": [0.11, 0.12, 0.13],
        },
    }
    meta.update(overrides)
    return meta


def test_r33_gnn_profile_requires_n_seeds_3_and_keeps_profile_string_unchanged():
    assert R33_PROFILE == "active8-release-model-profiles-v7-r33-exo131"
    gnn = model_profile("GNN", schema_version=R33_PROFILE)
    assert gnn["payload_config"]["n_seeds"] == GNN_N_SEEDS == 3
    assert gnn["required_effective_config"]["n_seeds"] == 3
    assert gnn["payload_config"]["seed"] == 42
    assert gnn["required_effective_config"]["seed"] == 42

    # Other models must NOT be touched (PatchTST stays unchanged).
    patchtst = model_profile("PatchTST", schema_version=R33_PROFILE)
    assert "n_seeds" not in patchtst["payload_config"]
    assert "price_transform" not in patchtst["payload_config"]


def test_legacy_r33_gnn_attestation_validates_while_new_contract_emits_only_new_profile():
    snapshot = {"snapshot_id": "backtest_dataset:2026-12-29:test", "business_date": "2026-12-29"}
    contract = build_release_training_contract(
        run_date="2026-12-29",
        dataset_snapshot=snapshot,
        producer_source_sha=SOURCE_SHA,
        model_profile_schema_version=R33_PROFILE,
        models=["LightGBM", "ExtraTrees", "TabM", "GNN"],
    )
    # New contract ALWAYS emits ONLY the new 3-seed GNN profile.
    assert contract["model_profiles"]["GNN"]["payload_config"]["n_seeds"] == 3
    assert contract["model_profiles"]["GNN"]["required_effective_config"]["n_seeds"] == 3

    # Explicit 1-of-2 allowlist for R33 GNN attestation validation.
    accepted = accepted_model_profiles_for_attestation("GNN", schema_version=R33_PROFILE)
    assert len(accepted) == 2
    new_profile, legacy_profile = accepted
    assert new_profile["required_effective_config"]["n_seeds"] == 3
    assert "n_seeds" not in legacy_profile["payload_config"]
    assert "n_seeds" not in legacy_profile["required_effective_config"]

    # 1) New 3-seed attestation validates cleanly.
    new_att = build_model_training_config_attestation(
        contract=contract,
        model_name="GNN",
        effective_config=new_profile["required_effective_config"],
    )
    assert validate_model_training_config_attestation(new_att, expected_model_name="GNN") == new_att
    assert not is_legacy_r33_gnn_attestation(new_att)

    # 2) Pre-#1050 legacy 1-seed R33 GNN attestation (without n_seeds) STILL validates for rollback!
    legacy_eff = copy.deepcopy(legacy_profile["required_effective_config"])
    legacy_att = {
        "schema_version": "model-training-config-attestation-v2",
        "release_contract_checksum": "d" * 64,
        "model_name": "GNN",
        "model_spec": contract["model_specs"]["GNN"],
        "model_profile_schema_version": R33_PROFILE,
        "model_profile": legacy_profile,
        "model_profile_checksum": profile_checksum(legacy_profile),
        "configuration_selection_mode": "single_predeclared_config",
        "selection_trials": 1,
        "pbo_applicability": "not_applicable_without_model_configuration_selection",
        "effective_config": legacy_eff,
        "effective_config_checksum": _checksum(legacy_eff),
        "producer_source_sha": SOURCE_SHA,
        "run_date": "2026-11-30",
        "dataset_snapshot_id": snapshot["snapshot_id"],
        "dataset_snapshot_schema_version": "unspecified",
        "dataset_snapshot_checksum": contract["dataset_snapshot_checksum"],
        "input_lineage": contract["input_lineage"],
    }
    legacy_att["attestation_checksum"] = _checksum(legacy_att)
    assert validate_model_training_config_attestation(legacy_att, expected_model_name="GNN") == legacy_att
    assert is_legacy_r33_gnn_attestation(legacy_att)

    # 3) Any non-3 n_seeds (e.g. n_seeds=2 or n_seeds=1) MUST be rejected!
    bad_profile = copy.deepcopy(new_profile)
    bad_profile["payload_config"]["n_seeds"] = 2
    bad_profile["required_effective_config"]["n_seeds"] = 2
    bad_eff = copy.deepcopy(bad_profile["required_effective_config"])
    bad_att = {
        **{k: v for k, v in legacy_att.items() if k != "attestation_checksum"},
        "model_profile": bad_profile,
        "model_profile_checksum": profile_checksum(bad_profile),
        "effective_config": bad_eff,
        "effective_config_checksum": _checksum(bad_eff),
    }
    bad_att["attestation_checksum"] = _checksum(bad_att)
    with pytest.raises(ValueError, match="model_training_config_attestation_profile_mismatch"):
        validate_model_training_config_attestation(bad_att, expected_model_name="GNN")

    # 4) New release contract receipts reject a legacy GNN attestation (even if contract_checksum matched).
    forged_legacy_for_new = {
        **{k: v for k, v in legacy_att.items() if k != "attestation_checksum"},
        "release_contract_checksum": contract["contract_checksum"],
        "run_date": "2026-12-29",
    }
    forged_legacy_for_new["attestation_checksum"] = _checksum(forged_legacy_for_new)
    receipts = {}
    for m in contract["models"]:
        att = (
            forged_legacy_for_new
            if m == "GNN"
            else build_model_training_config_attestation(
                contract=contract,
                model_name=m,
                effective_config=contract["model_profiles"][m]["required_effective_config"],
            )
        )
        receipts[m] = {
            "version": "v1",
            "artifact_path": f"universal/{m.lower()}/v1.bin",
            "metadata_path": f"universal/{m.lower()}/metadata_v1.json",
            "checksum": "e" * 64,
            "metadata": {
                "version": "v1",
                "checksum": "e" * 64,
                "model_training_config_attestation": att,
            },
        }
    with pytest.raises(ValueError, match="release_artifact_receipt_profile_mismatch:GNN"):
        validate_release_artifact_receipts(contract=contract, receipts=receipts)


def test_gnn_metadata_blocker_and_registry_wiring():
    assert gnn_metadata_blocker(_valid_gnn_v2_metadata()) is None
    assert gnn_metadata_blocker(_valid_gnn_v2_metadata(artifact_schema=GNN_ARTIFACT_SCHEMA_V1)) == "artifact_schema"
    assert gnn_metadata_blocker(_valid_gnn_v2_metadata(n_seeds=1)) == "n_seeds"
    assert gnn_metadata_blocker(_valid_gnn_v2_metadata(n_seeds=True)) == "n_seeds"
    assert gnn_metadata_blocker(_valid_gnn_v2_metadata(seeds=[42, 42, 2042])) == "seeds"
    assert gnn_metadata_blocker(_valid_gnn_v2_metadata(seeds=[42, 1042])) == "seeds"

    bad_tp = _valid_gnn_v2_metadata()
    bad_tp["training_params"]["seed"] = 2042  # recorded last seed instead of k=0!
    assert gnn_metadata_blocker(bad_tp) == "training_params"

    bad_ens = _valid_gnn_v2_metadata()
    bad_ens["seed_ensemble"]["per_seed_cross_sectional_std"] = [0.1, 0.2]
    assert gnn_metadata_blocker(bad_ens) == "seed_ensemble"

    # Registry wiring: new R33 GNN with valid v2 metadata passes GNN seed check; tampered fails.
    snapshot = {"snapshot_id": "backtest_dataset:2026-12-29:test", "business_date": "2026-12-29"}
    contract = build_release_training_contract(
        run_date="2026-12-29",
        dataset_snapshot=snapshot,
        producer_source_sha=SOURCE_SHA,
        model_profile_schema_version=R33_PROFILE,
        models=["LightGBM", "ExtraTrees", "TabM", "GNN"],
    )
    new_att = build_model_training_config_attestation(
        contract=contract,
        model_name="GNN",
        effective_config=contract["model_profiles"]["GNN"]["required_effective_config"],
    )

    def _gnn_row(meta: dict[str, Any]) -> dict[str, Any]:
        return {
            "artifact_id": "GNN:v1050:oof_full_fit_release",
            "model_name": "GNN",
            "version": "v1050",
            "candidate_type": "oof_full_fit_release",
            "source_run_date": "2026-12-29",
            "artifact_path": "universal/gnn/v1050.pt",
            "checksum": "sha256:" + "f" * 64,
            "trained_from_snapshot": json.dumps(snapshot),
            "metadata": {
                "feature_policy_schema_version": "model-feature-policy-v2",
                "target_semantic_version": "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4",
                "checksum": "sha256:" + "f" * 64,
                "producer_source_sha": SOURCE_SHA,
                **meta,
            },
        }

    ok_blockers = {
        b["code"]
        for b in registry.artifact_promotion_blockers(
            _gnn_row({**_valid_gnn_v2_metadata(), "model_training_config_attestation": new_att})
        )
    }
    assert "gnn_artifact_contract_invalid" not in ok_blockers

    bad_blockers = {
        b["code"]
        for b in registry.artifact_promotion_blockers(
            _gnn_row({**_valid_gnn_v2_metadata(n_seeds=1), "model_training_config_attestation": new_att})
        )
    }
    assert "gnn_artifact_contract_invalid" in bad_blockers

    missing_seed_blockers = {
        b["code"]
        for b in registry.artifact_promotion_blockers(
            _gnn_row({"artifact_schema": GNN_ARTIFACT_SCHEMA_V1, "model_name": "GNN", "model_training_config_attestation": new_att})
        )
    }
    assert "gnn_artifact_contract_invalid" in missing_seed_blockers

    # Legacy rollback GNN artifact with verified pre-#1050 R33 attestation is NOT blocked by gnn_metadata_blocker.
    _, legacy_profile = accepted_model_profiles_for_attestation("GNN", schema_version=R33_PROFILE)
    legacy_eff = copy.deepcopy(legacy_profile["required_effective_config"])
    legacy_att = {
        "schema_version": "model-training-config-attestation-v2",
        "release_contract_checksum": "d" * 64,
        "model_name": "GNN",
        "model_spec": contract["model_specs"]["GNN"],
        "model_profile_schema_version": R33_PROFILE,
        "model_profile": legacy_profile,
        "model_profile_checksum": profile_checksum(legacy_profile),
        "configuration_selection_mode": "single_predeclared_config",
        "selection_trials": 1,
        "pbo_applicability": "not_applicable_without_model_configuration_selection",
        "effective_config": legacy_eff,
        "effective_config_checksum": _checksum(legacy_eff),
        "producer_source_sha": SOURCE_SHA,
        "run_date": "2026-12-29",
        "dataset_snapshot_id": snapshot["snapshot_id"],
        "dataset_snapshot_schema_version": "unspecified",
        "dataset_snapshot_checksum": contract["dataset_snapshot_checksum"],
        "input_lineage": contract["input_lineage"],
    }
    legacy_att["attestation_checksum"] = _checksum(legacy_att)
    legacy_blockers = {
        b["code"]
        for b in registry.artifact_promotion_blockers(
            _gnn_row({"artifact_schema": GNN_ARTIFACT_SCHEMA_V1, "model_name": "GNN", "model_training_config_attestation": legacy_att})
        )
    }
    assert "gnn_artifact_contract_invalid" not in legacy_blockers

    # Verify model_serving_resolver.py is untouched (does NOT wire gnn_metadata_blocker -> no L3 re-pin).
    resolver_src = (ROOT / "ml-controller" / "services" / "model_serving_resolver.py").read_text(encoding="utf-8")
    assert "gnn_metadata_blocker" not in resolver_src


def test_equivalence_table_removes_legacy_l4_gnn_grade_only():
    eq_path = ROOT / "ml-controller" / "services" / "r33_colab_equivalence_v1.json"
    eq = json.loads(eq_path.read_text(encoding="utf-8"))
    l4_key = "a9057a1ab7976e93ae8e2b92e39b5ad3b7959c40d2f18074806d1e766c4d1628"
    assert l4_key in eq
    assert "GNN" not in eq[l4_key]
    assert eq[l4_key]["PatchTST"] == "E"
    assert eq[l4_key]["LightGBM"] == "E"
    # Card #1062: 3-seed GNN passed A100 independent 2x retrain comparison (receipt edfc167d999e)
    # and formal-vs-research CPU parity (receipt 87d00f7a79a4), upgrading `<lock>|A100` GNN to "R"
    # while legacy L4 single-seed GNN remains absent.
    assert eq[f"{l4_key}|A100"].get("GNN") == "R"
