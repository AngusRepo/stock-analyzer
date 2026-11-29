"""Predeclared per-model profiles for the formal Active-8 canonical OOF/full-fit release train."""

from __future__ import annotations
from .formal_feature_contract import PRICE131_PROFILE, EXO131_PROFILE, R33_PROFILE, PROFILES131, FEATURE131_SEMANTIC

import copy
import hashlib
import json
from typing import Any


LEGACY_MODEL_PROFILE_SCHEMA_VERSION = "active8-release-model-profiles-v1"
FULL_POOL_MODEL_PROFILE_SCHEMA_VERSION = "active8-release-model-profiles-v2"
MODEL_PROFILE_SCHEMA_VERSION = "active8-release-model-profiles-v3"
TIMEXER_PRICE_PROFILE_SCHEMA = "active8-release-model-profiles-v4-timexer-price"
TIMEXER_EXO_PROFILE_SCHEMA = "active8-release-model-profiles-v4-timexer-exo137"
SUPPORTED_MODEL_PROFILE_SCHEMAS = {LEGACY_MODEL_PROFILE_SCHEMA_VERSION, FULL_POOL_MODEL_PROFILE_SCHEMA_VERSION,
    MODEL_PROFILE_SCHEMA_VERSION, TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA, *PROFILES131}
TARGET_SEMANTIC = "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
SCORE_SEMANTIC = "same-market-same-date-average-tie-percentile-rank-v2"

_CUDA_REPRODUCIBILITY = {
    "seed": 42,
    "torch_available": True,
    "torch_deterministic_algorithms": True,
    "torch_deterministic_warn_only": True,
    "cudnn_benchmark": False,
    "cublas_workspace_config": ":4096:8",
}

ACTIVE8_RELEASE_MODEL_PROFILES: dict[str, dict[str, Any]] = {
    "LightGBM": {
        "runtime": {"executor": "modal_cpu", "configuration_selection": "none"},
        "payload_config": {"seed": 42},
        "required_effective_config": {
            "estimator_params": {
                "n_estimators": 300,
                "max_depth": 6,
                "learning_rate": 0.03,
                "num_leaves": 63,
                "subsample": 0.8,
                "colsample_bytree": 0.8,
                "min_child_samples": 20,
                "random_state": 42,
            },
            "target_semantic_version": TARGET_SEMANTIC,
            "score_semantic": SCORE_SEMANTIC,
        },
    },
    "XGBoost": {
        "runtime": {"executor": "modal_cpu", "configuration_selection": "none"},
        "payload_config": {"seed": 42},
        "required_effective_config": {
            "estimator_params": {
                "n_estimators": 300,
                "max_depth": 6,
                "learning_rate": 0.03,
                "subsample": 0.8,
                "colsample_bytree": 0.8,
                "random_state": 42,
            },
            "target_semantic_version": TARGET_SEMANTIC,
            "score_semantic": SCORE_SEMANTIC,
        },
    },
    "ExtraTrees": {
        "runtime": {"executor": "modal_cpu", "configuration_selection": "none"},
        "payload_config": {"seed": 42},
        "required_effective_config": {
            "estimator_params": {
                "n_estimators": 300,
                "max_depth": 8,
                "min_samples_split": 10,
                "min_samples_leaf": 5,
                "max_features": "sqrt",
                "bootstrap": True,
                "random_state": 42,
            },
            "target_semantic_version": TARGET_SEMANTIC,
            "score_semantic": SCORE_SEMANTIC,
        },
    },
    "TabM": {
        "runtime": {"executor": "modal_l4", "configuration_selection": "none"},
        "payload_config": {
            "epochs": 16,
            "batch_size": 1024,
            "lr": 0.002,
            "weight_decay": 0.0003,
            "standardization_clip": 8.0,
            "seed": 42,
        },
        "required_effective_config": {
            "epochs": 16,
            "batch_size": 1024,
            "lr": 0.002,
            "weight_decay": 0.0003,
            "standardization_clip": 8.0,
            "device": "cuda",
            "seed": 42,
            "reproducibility": _CUDA_REPRODUCIBILITY,
            "target_semantic_version": TARGET_SEMANTIC,
        },
    },
    "GNN": {
        "runtime": {"executor": "modal_l4", "configuration_selection": "none"},
        "payload_config": {
            "epochs": 36,
            "hidden_dim": 64,
            "dropout": 0.12,
            "lr": 0.003,
            "weight_decay": 0.0001,
            "max_train_dates_per_epoch": 120,
            "edge_top_k": 8,
            "edge_threshold": 0.25,
            "standardization_clip": 8.0,
            "seed": 42,
        },
        "required_effective_config": {
            "epochs": 36,
            "hidden_dim": 64,
            "dropout": 0.12,
            "lr": 0.003,
            "weight_decay": 0.0001,
            "max_train_dates_per_epoch": 120,
            "edge_top_k": 8,
            "edge_threshold": 0.25,
            "standardization_clip": 8.0,
            "device": "cuda",
            "seed": 42,
            "reproducibility": _CUDA_REPRODUCIBILITY,
            "target_semantic_version": TARGET_SEMANTIC,
        },
    },
    "DLinear": {
        "runtime": {"executor": "modal_l4", "configuration_selection": "none"},
        "payload_config": {
            "seq_len": 512,
            "pred_len": 5,
            "kernel": 25,
            "n_epochs": 30,
            "batch_size": 256,
            "lr": 0.001,
            "val_ratio": 0.15,
            "seed": 42,
            "device": "cuda",
        },
        "required_effective_config": {
            "seq_len": 512,
            "pred_len": 5,
            "kernel": 25,
            "n_epochs": 30,
            "batch_size": 256,
            "lr": 0.001,
            "val_ratio": 0.15,
            "device": "cuda",
            "seed": 42,
            "reproducibility": _CUDA_REPRODUCIBILITY,
            "target_semantic_version": TARGET_SEMANTIC,
        },
    },
    "PatchTST": {
        "runtime": {
            "executor": "modal_l4",
            "configuration_selection": "none",
            "research_receipt": "patchtst-full-pit-outer-oof-5x3-2026-08-25",
            "research_receipt_sha256": "e369dc7541a91d03dad4c66d8bac6ced8092c6fc3b8e7b193f7a31336712a675",
            "research_summary_receipt_path": "ml-controller/research_receipts/patchtst-full-pit-outer-oof-5x3-2026-08-25.json",
            "research_summary_receipt_sha256": "2fd06a7531729417ce05d0f4a3292469f510761f11fcb44d02817cc252d4497e",
            "research_source_bundle_checksum": "68106ea56ca74d8c31a3475107a2ee71c589290dced584a2386a144e5a1f693a",
            "research_gate_passed": True,
            "research_production_effect": False,
            "research_runs": 15,
        },
        "payload_config": {
            "seq_len": 512,
            "pred_len": 5,
            "max_steps": 120,
            "batch_size": 256,
            "max_series": 1024,
            "validation_folds": 5,
            "seed": 42,
            "device": "cuda",
            "oof_training_history_mode": "full_pit_history",
            "trainer_deterministic": True,
            "learning_rate": 0.0001,
            "windows_batch_size": 1024,
            "inference_windows_batch_size": 1024,
            "scaler_type": "identity",
            "step_size": 1,
            "patch_len": 16,
            "stride": 8,
            "revin": True,
        },
        "required_effective_config": {
            "seq_len": 512,
            "pred_len": 5,
            "max_steps": 120,
            "batch_size": 256,
            "seed": 42,
            "max_series": 1024,
            "validation_folds": 5,
            "runtime_device": "cuda",
            "runtime_package": "neuralforecast==3.1.9",
            "reproducibility": _CUDA_REPRODUCIBILITY,
            "training_options": {
                "oof_training_history_mode": "full_pit_history",
                "trainer_deterministic": True,
                "trainer_benchmark": False,
                "learning_rate": 0.0001,
                "windows_batch_size": 1024,
                "inference_windows_batch_size": 1024,
                "scaler_type": "identity",
                "step_size": 1,
                "patch_len": 16,
                "stride": 8,
                "revin": True,
            },
            "target_semantic_version": TARGET_SEMANTIC,
        },
    },
    "iTransformer": {
        "runtime": {"executor": "modal_l4", "configuration_selection": "none"},
        "payload_config": {
            "seq_len": 512,
            "pred_len": 5,
            "max_steps": 30,
            "batch_size": 128,
            "max_series": 1024,
            "validation_folds": 5,
            "seed": 42,
            "device": "cuda",
            "oof_training_history_mode": "full_pit_history",
            "trainer_deterministic": True,
            "learning_rate": 0.001,
            "windows_batch_size": 32,
            "inference_windows_batch_size": 32,
            "scaler_type": "identity",
            "step_size": 1,
        },
        "required_effective_config": {
            "seq_len": 512,
            "pred_len": 5,
            "max_steps": 30,
            "batch_size": 128,
            "seed": 42,
            "max_series": 1024,
            "validation_folds": 5,
            "runtime_device": "cuda",
            "runtime_package": "neuralforecast==3.1.9",
            "reproducibility": _CUDA_REPRODUCIBILITY,
            "training_options": {
                "oof_training_history_mode": "full_pit_history",
                "trainer_deterministic": True,
                "trainer_benchmark": False,
                "learning_rate": 0.001,
                "windows_batch_size": 32,
                "inference_windows_batch_size": 32,
                "scaler_type": "identity",
                "step_size": 1,
            },
            "target_semantic_version": TARGET_SEMANTIC,
        },
    },
}


# Keep historical attestation validation exact. New releases remove stock-count
# caps while preserving every neural architecture and optimization setting.
_LEGACY_MODEL_PROFILES = copy.deepcopy(ACTIVE8_RELEASE_MODEL_PROFILES)
for _model in ("PatchTST", "iTransformer"):
    for _section in ("payload_config", "required_effective_config"):
        ACTIVE8_RELEASE_MODEL_PROFILES[_model][_section]["max_series"] = 0


_FULL_POOL_MODEL_PROFILES = copy.deepcopy(ACTIVE8_RELEASE_MODEL_PROFILES)
ACTIVE8_RELEASE_MODEL_PROFILES["LightGBM"]["required_effective_config"]["estimator_params"]["subsample_freq"] = 1
ACTIVE8_RELEASE_MODEL_PROFILES["TabM"]["required_effective_config"]["output_contract"] = "tabm-member-smoothl1-mean-sigmoid-v2"
for _model in ("PatchTST", "iTransformer"):
    ACTIVE8_RELEASE_MODEL_PROFILES[_model]["required_effective_config"]["runtime_package"] = "neuralforecast==3.2.2"


for _model, _architecture in {
    "PatchTST": {"hidden_size": 128, "encoder_layers": 3, "n_heads": 16,
                 "linear_hidden_size": 256, "dropout": 0.2},
    "iTransformer": {"hidden_size": 512, "n_heads": 8, "e_layers": 2,
                     "d_ff": 2048, "dropout": 0.1, "use_norm": True},
}.items():
    ACTIVE8_RELEASE_MODEL_PROFILES[_model]["payload_config"].update(_architecture)
    ACTIVE8_RELEASE_MODEL_PROFILES[_model]["required_effective_config"]["training_options"].update(_architecture)


def _timexer_profiles(exogenous: bool) -> dict:
    profiles = copy.deepcopy(ACTIVE8_RELEASE_MODEL_PROFILES)
    profiles.pop("DLinear")
    for name in ("LightGBM", "XGBoost", "ExtraTrees"):
        profiles[name]["payload_config"].update(
            skip_feature_pool=True, feature_release_mode="accepted_ab_full137")
        profiles[name]["required_effective_config"].update(
            feature_count=137, feature_release_mode="accepted_ab_full137")
    settings = {"official_commit": "76011909357972bd55a27adba2e1be994d81b327",
        "seq_len": 168, "patch_len": 24, "pred_len": 5, "d_model": 512, "d_ff": 512,
        "e_layers": 3, "n_heads": 8, "dropout": .1, "use_norm": True,
        "epochs": 10, "learning_rate": .0001, "batch_size": 64, "seed": 42,
        "max_exogenous_staleness_sessions": 1}
    required = {"settings": settings, "exogenous": exogenous, "device": "cuda",
        "target_semantic_version": TARGET_SEMANTIC, "torch_float32_matmul_precision": "high",
        "checkpoint_selection": "purged_inner_epoch_then_full_train_refit"}
    profiles["TimeXer"] = {
        "runtime": {"executor": "modal_l4", "configuration_selection": "purged_inner_epoch_only",
            "official_commit": settings["official_commit"], "replacement_for": "DLinear"},
        "payload_config": {"settings": copy.deepcopy(settings), "exogenous": exogenous, "device": "cuda"},
        "required_effective_config": required,
    }
    return profiles


def _feature131_profiles(exogenous: bool) -> dict:
    profiles = _timexer_profiles(exogenous)
    for name, profile in profiles.items():
        profile["payload_config"]["feature_semantic_version"] = FEATURE131_SEMANTIC
        if name in {"LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN"}:
            profile["payload_config"]["feature_release_mode"] = "approved_full131_v1"
        if name in {"LightGBM", "XGBoost", "ExtraTrees"}:
            profile["required_effective_config"].update(feature_count=131, feature_release_mode="approved_full131_v1")
    profiles["TimeXer"]["payload_config"]["settings"]["feature_history_schema"] = FEATURE131_SEMANTIC
    profiles["TimeXer"]["required_effective_config"]["settings"]["feature_history_schema"] = FEATURE131_SEMANTIC
    return profiles


def _r33_profiles() -> dict:
    """R33 four-model release (exo131 trees, TabM, GNN). The sequence families left the roster on
    2026-11-07 after the G5 #3 cohort put all three at OOF rank IC ~0; they return only through a
    redesigned challenger that passes CPCV."""
    from services.alpha_model_roster import R33_EXCLUDED_MODELS
    profiles = _feature131_profiles(True)
    for name in R33_EXCLUDED_MODELS:
        profiles.pop(name)
    # NF folds and full-fit train only complete horizons; the flag is also what makes the NF
    # runtime write the fold's train_label_known_max attestation (G5 #3 PatchTST had none).
    for name in ("PatchTST", "iTransformer"):
        if name in profiles:
            profiles[name]["payload_config"]["nf_require_complete_horizon"] = True
            profiles[name]["required_effective_config"]["training_options"]["nf_require_complete_horizon"] = True
    return profiles


# Market-conditioner challengers (ml-service app/market_conditioner.py): the base family's R33
# profile plus its arm. Feature counts are data/feature_registry/market_conditioner_contract_v1.json
# arms[*].feature_count (a test pins the two equal).
MARKET_CONDITIONER_RELEASE_MODE = "market_conditioner_ablation_v1"
MARKET_CONDITIONER_ARM_FEATURE_COUNTS = {"mkt0": 129, "mkt9": 138, "mkt16": 145}


def market_challenger_metadata_blocker(model_name: str, metadata: dict[str, Any]) -> str | None:
    """Structural check of a challenger artifact's market_conditioner block (ml-service
    market_conditioner_release.artifact_conditioner_metadata), for the registry and the serving
    resolver: alias, base, arm, and the arm's feature names equal to the artifact's, bound by the
    training receipt's sha256 and the arm's declared count. None when it holds."""
    from services.alpha_model_roster import R33_CHALLENGER_BASE
    if model_name not in R33_CHALLENGER_BASE:
        return "not_a_challenger"
    family, arm = R33_CHALLENGER_BASE[model_name]
    metadata = metadata if isinstance(metadata, dict) else {}
    block = metadata.get("market_conditioner") if isinstance(metadata.get("market_conditioner"), dict) else {}
    names = block.get("feature_names")
    if (block.get("schema_version") != "market-conditioner-artifact-v1" or block.get("alias") != model_name
            or block.get("base_model") != family or block.get("arm") != arm
            or str(metadata.get("model_name") or "") != model_name):
        return "identity"
    if (not isinstance(names, list) or names != metadata.get("feature_names")
            or len(names) != MARKET_CONDITIONER_ARM_FEATURE_COUNTS.get(arm)):
        return "feature_names"
    receipt = block.get("receipt") if isinstance(block.get("receipt"), dict) else {}
    digest = hashlib.sha256(json.dumps(names, separators=(",", ":")).encode()).hexdigest()
    if receipt.get("feature_names_sha256") != digest or receipt.get("arm") != arm:
        return "receipt"
    return None


def challenger_profiles(*, execution_profile: str | None = None,
                        schema_version: str = MODEL_PROFILE_SCHEMA_VERSION) -> dict[str, dict[str, Any]]:
    """{alias: profile} for the servable challengers of a profile schema; only R33 has them.

    The fold OOF trained the alias on its base family's payload plus the arm (modal_app fold
    challenger slot); the full-fit uses the same payload, so the served model is the validated one."""
    if schema_version != R33_PROFILE:
        return {}
    from services.alpha_model_roster import R33_CHALLENGER_BASE, R33_CHALLENGER_MODELS
    base = model_profiles(execution_profile=execution_profile, schema_version=schema_version)
    out: dict[str, dict[str, Any]] = {}
    for alias in R33_CHALLENGER_MODELS:
        family, arm = R33_CHALLENGER_BASE[alias]
        if family not in base:
            continue
        profile = copy.deepcopy(base[family])
        profile["runtime"].update(challenger_base=family, market_conditioner_arm=arm)
        profile["payload_config"].update(
            feature_release_mode=MARKET_CONDITIONER_RELEASE_MODE, market_conditioner_arm=arm,
            challenger_model=family, oof_model_alias=alias)
        if family in {"LightGBM", "ExtraTrees"}:
            profile["required_effective_config"].update(
                feature_count=MARKET_CONDITIONER_ARM_FEATURE_COUNTS[arm],
                feature_release_mode=MARKET_CONDITIONER_RELEASE_MODE)
        out[alias] = profile
    return out


def _canonical(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _canonical(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_canonical(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def checksum(value: dict[str, Any]) -> str:
    raw = json.dumps(_canonical(value), sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


LOCAL_EXECUTION_PROFILE = "local-cpu-directml-v1"


def model_profile(model_name: str, *, execution_profile: str | None = None,
                  schema_version: str = MODEL_PROFILE_SCHEMA_VERSION) -> dict[str, Any]:
    model = str(model_name or "").strip()
    profiles = model_profiles(execution_profile=execution_profile, schema_version=schema_version)
    if model not in profiles:
        profiles = challenger_profiles(execution_profile=execution_profile, schema_version=schema_version)
    if model not in profiles:
        raise ValueError(f"release_model_profile_missing:{model}")
    return profiles[model]


def model_profiles(*, execution_profile: str | None = None,
                   schema_version: str = MODEL_PROFILE_SCHEMA_VERSION) -> dict[str, dict[str, Any]]:
    if schema_version not in SUPPORTED_MODEL_PROFILE_SCHEMAS:
        raise ValueError("release_model_profile_schema_invalid")
    profiles = copy.deepcopy({
        LEGACY_MODEL_PROFILE_SCHEMA_VERSION: _LEGACY_MODEL_PROFILES,
        FULL_POOL_MODEL_PROFILE_SCHEMA_VERSION: _FULL_POOL_MODEL_PROFILES,
        MODEL_PROFILE_SCHEMA_VERSION: ACTIVE8_RELEASE_MODEL_PROFILES,
        TIMEXER_PRICE_PROFILE_SCHEMA: _timexer_profiles(False),
        TIMEXER_EXO_PROFILE_SCHEMA: _timexer_profiles(True),
        PRICE131_PROFILE: _feature131_profiles(False),
        EXO131_PROFILE: _feature131_profiles(True),
        R33_PROFILE: _r33_profiles(),
    }[schema_version])
    if execution_profile is None:
        return profiles
    if execution_profile != LOCAL_EXECUTION_PROFILE:
        raise ValueError("release_execution_profile_invalid")
    # Only execution placement differs. Capacity, data and validation stay fixed.
    for model, profile in profiles.items():
        device = "privateuseone:0" if model == "TabM" else "cpu"
        profile["runtime"]["executor"] = "local_directml" if model == "TabM" else "local_cpu"
        for settings in (profile["payload_config"], profile["required_effective_config"]):
            for key in ("device", "runtime_device"):
                if key in settings:
                    settings[key] = device
    return profiles


def release_model_payload(model_name: str, *, execution_profile: str | None = None,
                          schema_version: str = MODEL_PROFILE_SCHEMA_VERSION) -> dict[str, Any]:
    return copy.deepcopy(model_profile(model_name, execution_profile=execution_profile,
                                      schema_version=schema_version)["payload_config"])


def require_nested_subset(actual: Any, required: Any, *, path: str = "effective_config") -> None:
    if isinstance(required, dict):
        if not isinstance(actual, dict):
            raise ValueError(f"release_model_profile_type_mismatch:{path}")
        for key, value in required.items():
            if key not in actual:
                raise ValueError(f"release_model_profile_field_missing:{path}.{key}")
            require_nested_subset(actual[key], value, path=f"{path}.{key}")
        return
    if actual != required:
        raise ValueError(f"release_model_profile_value_mismatch:{path}:expected={required}:actual={actual}")


def validate_profiles(profiles: dict[str, Any], *, execution_profile: str | None = None,
                      schema_version: str = MODEL_PROFILE_SCHEMA_VERSION) -> dict[str, Any]:
    if profiles != model_profiles(execution_profile=execution_profile, schema_version=schema_version):
        raise ValueError("release_model_profiles_mismatch")
    return profiles
