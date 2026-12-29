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
            # Base seed; R33 3-seed schedule is base_seed + window_id + 1000 * k (k=0,1,2; full-fit window_id=0).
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
            # Base seed; R33 3-seed schedule is base_seed + window_id + 1000 * k (k=0,1,2; full-fit window_id=0).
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
    from services.alpha_model_roster import R33_EXCLUDED_MODELS, R33_MODELS
    profiles = _feature131_profiles(True)
    for name in R33_EXCLUDED_MODELS:
        profiles.pop(name)
    # NF folds and full-fit train only complete horizons; the flag is also what makes the NF
    # runtime write the fold's train_label_known_max attestation (G5 #3 PatchTST had none).
    for name in ("PatchTST", "iTransformer"):
        if name in profiles:
            profiles[name]["payload_config"]["nf_require_complete_horizon"] = True
            profiles[name]["required_effective_config"]["training_options"]["nf_require_complete_horizon"] = True
    # The training roster owns the additions too (a test that pins an older roster drops them).
    profiles.update({k: v for k, v in _r33_family_addition_profiles().items() if k in R33_MODELS})
    # Card #1050: R33 GNN uses a 3-seed ensemble (seed_k = 42 + window_id + 1000 * k; payload seed=42 is base seed).
    # R33_PROFILE string stays unchanged; historical 1-seed attestations are handled explicitly in
    # accepted_model_profiles_for_attestation() while new contracts always emit n_seeds=3.
    if "GNN" in profiles:
        profiles["GNN"]["payload_config"]["n_seeds"] = GNN_N_SEEDS
        profiles["GNN"]["required_effective_config"]["n_seeds"] = GNN_N_SEEDS
    return profiles


# Wei 2026-12-06: ALSTM (Qlib ALSTM/GRU on Alpha360 windows) joins the R33 families. Fold: early stop on
# the inner/valid MSE (patience 20); full fit: fixed 2 epochs, no validation split. Seed 0 is the
# research seed its fold OOF parity was measured with (scripts/alstm_parity.py).
ALSTM_SETTINGS = {"n_epochs": 200, "early_stop": 20, "full_fit_epochs": 2, "lr": 0.001, "batch_size": 800,
                  "hidden_size": 64, "num_layers": 2, "dropout": 0.0, "seq_len": 60, "seed": 0}

# Wei 2026-12-15 (Card #713-D2/D3/D4): ModernNCA & MASTER join the R33 formal families.
# Aligned with registrations/r33_decouple_713_r0_matrix.json and D2/D3 DEFAULT_CONFIG.
MODERNNCA_SETTINGS = {
    "d_embed": 128, "d_hidden": 256, "dropout": 0.2, "use_plr": True, "n_freq": 8, "plr_sigma": 0.2,
    "lr": 1.5e-3, "weight_decay": 1e-4, "batch_size": 2048, "train_bank_size": 1024, "eval_bank_size": 8192,
    "max_epochs": 12, "early_stop": 4, "n_seeds": 3, "use_bf16": False,
}
MASTER_SETTINGS = {
    "d_model": 64, "nhead": 4, "dropout": 0.2, "seq_len": 20, "c_in": 28,
    "lr": 4e-4, "weight_decay": 1e-4, "max_epochs": 25, "early_stop": 5, "n_seeds": 3,
    "gate_mode": "mkt16", "target": "5d", "use_bf16": False,
}


def _r33_family_addition_profiles() -> dict:
    return {
        "ALSTM": {
            "runtime": {"executor": "modal_l4", "configuration_selection": "purged_inner_early_stop_then_fixed_epoch_full_fit"},
            "payload_config": {"seed": ALSTM_SETTINGS["seed"], "device": "cuda", "n_epochs": ALSTM_SETTINGS["n_epochs"],
                               "early_stop": ALSTM_SETTINGS["early_stop"], "full_fit_epochs": ALSTM_SETTINGS["full_fit_epochs"]},
            "required_effective_config": {**ALSTM_SETTINGS, "device": "cuda",
                                          "reproducibility": {**_CUDA_REPRODUCIBILITY, "seed": ALSTM_SETTINGS["seed"]},
                                          "target_semantic_version": TARGET_SEMANTIC},
        },
        "ModernNCA": {
            "runtime": {"executor": "modal_l4", "configuration_selection": "purged_inner_early_stop_then_median_epoch_full_fit"},
            "payload_config": {"device": "cuda", "max_epochs": MODERNNCA_SETTINGS["max_epochs"],
                               "early_stop": MODERNNCA_SETTINGS["early_stop"], "n_seeds": MODERNNCA_SETTINGS["n_seeds"],
                               "use_bf16": MODERNNCA_SETTINGS["use_bf16"]},
            "required_effective_config": {**MODERNNCA_SETTINGS, "device": "cuda",
                                          "reproducibility": {**_CUDA_REPRODUCIBILITY},
                                          "target_semantic_version": TARGET_SEMANTIC},
        },
        "MASTER": {
            "runtime": {"executor": "modal_l4", "configuration_selection": "purged_inner_early_stop_then_median_epoch_full_fit"},
            "payload_config": {"device": "cuda", "max_epochs": MASTER_SETTINGS["max_epochs"],
                               "early_stop": MASTER_SETTINGS["early_stop"], "n_seeds": MASTER_SETTINGS["n_seeds"],
                               "gate_mode": MASTER_SETTINGS["gate_mode"], "target_mode": MASTER_SETTINGS["target"],
                               "use_bf16": MASTER_SETTINGS["use_bf16"]},
            "required_effective_config": {**MASTER_SETTINGS, "device": "cuda",
                                          "reproducibility": {**_CUDA_REPRODUCIBILITY},
                                          "target_semantic_version": TARGET_SEMANTIC},
        },
    }


# Market-conditioner challengers (ml-service app/market_conditioner.py): the base family's R33
# profile plus its arm. Feature counts are data/feature_registry/market_conditioner_contract_v1.json
# arms[*].feature_count (a test pins the two equal).
MARKET_CONDITIONER_RELEASE_MODE = "market_conditioner_ablation_v1"
MARKET_CONDITIONER_ARM_FEATURE_COUNTS = {
    "mkt0": 129, "mkt9": 138, "mkt16": 145, "mkt18": 147, "mkt16o": 145, "mkt18o": 147,
}
# Data-variant challengers (ml-service app/variant_challengers.py): variant -> canonical transform key or chain.
VARIANT_DATA_TRANSFORMS = {
    "noetf": "exclude_etf",
    "notech": "market_block:mkt16+feature_pool:notech38+daily_rank_gauss",
    "chipfund": "market_block:mkt16+feature_pool:chipfund21+daily_rank_gauss",
    "h20": "label_horizon:20+market_block:mkt16+feature_pool:all131+daily_rank_gauss",
    "resid3": "label_resid3",
    "notech_mkt16o": "market_block:mkt16o+feature_pool:notech38+daily_rank_gauss",
    "chipfund_mkt16o": "market_block:mkt16o+feature_pool:chipfund21+daily_rank_gauss",
    "h20_mkt16o": "label_horizon:20+market_block:mkt16o+feature_pool:all131+daily_rank_gauss",
    "mkt16o": "market_block:mkt16o",
    "resid3_mkt16o": "label_resid3+market_block:mkt16o",
    "noetf_crash": "exclude_etf+stock_block:crash_state_v1",
}
# Feature counts for tabular data-variant challengers (a test pins this equal to
# ml-service variant_challengers.expected_feature_names).
VARIANT_FEATURE_COUNTS = {
    "noetf": 131,
    "notech": 54,
    "chipfund": 37,
    "h20": 145,
    "notech_mkt16o": 54,
    "chipfund_mkt16o": 37,
    "h20_mkt16o": 145,
    "noetf_crash": 132,
}
VARIANT_ARTIFACT_SCHEMA = "variant-challenger-artifact-v1"


def _variant_metadata_blocker(model_name: str, metadata: dict[str, Any]) -> str | None:
    """ml-service variant_challengers.artifact_variant_metadata: alias, base, variant, transform and its receipt."""
    from services.alpha_model_roster import R33_VARIANT_CHALLENGER_BASE
    family, variant = R33_VARIANT_CHALLENGER_BASE[model_name]
    block = metadata.get("variant_challenger") if isinstance(metadata.get("variant_challenger"), dict) else {}
    if (block.get("schema_version") != VARIANT_ARTIFACT_SCHEMA or block.get("alias") != model_name
            or block.get("base_model") != family or block.get("variant") != variant
            or block.get("data_transform") != VARIANT_DATA_TRANSFORMS[variant]
            or str(metadata.get("model_name") or "") != model_name):
        return "identity"
    receipt = block.get("receipt") if isinstance(block.get("receipt"), dict) else {}
    if receipt.get("transform") != VARIANT_DATA_TRANSFORMS[variant] or not isinstance(receipt.get("rows_out"), int):
        return "receipt"
    if family == "ModernNCA":
        nca_err = modernnca_metadata_blocker(metadata, expected_model_name=model_name)
        if nca_err:
            return f"modernnca_{nca_err}"
    if family == "MASTER":
        master_err = master_metadata_blocker(metadata, expected_model_name=model_name)
        if master_err:
            return f"master_{master_err}"
    return None


def market_challenger_metadata_blocker(model_name: str, metadata: dict[str, Any]) -> str | None:
    """Structural check of a challenger artifact's market_conditioner block (ml-service
    market_conditioner_release.artifact_conditioner_metadata), for the registry and the serving
    resolver: alias, base, arm, and the arm's feature names equal to the artifact's, bound by the
    training receipt's sha256 and the arm's declared count. None when it holds."""
    from services.alpha_model_roster import R33_CHALLENGER_BASE, R33_VARIANT_CHALLENGER_BASE
    if model_name not in R33_CHALLENGER_BASE:
        return "not_a_challenger"
    family, arm = R33_CHALLENGER_BASE[model_name]
    metadata = metadata if isinstance(metadata, dict) else {}
    if model_name in R33_VARIANT_CHALLENGER_BASE:
        return _variant_metadata_blocker(model_name, metadata)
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


ALSTM_ARTIFACT_SCHEMA = "torch_alstm_alpha360_v1"
ALSTM_INPUT_CONTRACT = "alstm-alpha360-input-v1"
ALSTM_WINDOW_INPUTS = 360  # 6 Alpha360 fields x 60 sessions


def alstm_metadata_blocker(metadata: dict[str, Any]) -> str | None:
    """Structural check of an ALSTM artifact's metadata (ml-service alstm_training): artifact schema,
    Alpha360 input contract, the stored RobustZScoreNorm statistics and the price-capture binding the
    windows were read from. None when it holds."""
    metadata = metadata if isinstance(metadata, dict) else {}
    if metadata.get("artifact_schema") != ALSTM_ARTIFACT_SCHEMA or str(metadata.get("model_name") or "") != "ALSTM":
        return "artifact_schema"
    contract = metadata.get("input_contract") if isinstance(metadata.get("input_contract"), dict) else {}
    if contract.get("schema_version") != ALSTM_INPUT_CONTRACT or int(contract.get("seq_len") or 0) != 60:
        return "input_contract"
    norm = metadata.get("input_normalization") if isinstance(metadata.get("input_normalization"), dict) else {}
    if (len(norm.get("median") or []) != ALSTM_WINDOW_INPUTS or len(norm.get("scale") or []) != ALSTM_WINDOW_INPUTS
            or norm.get("clip") != 3.0):
        return "input_normalization"
    capture = metadata.get("price_capture") if isinstance(metadata.get("price_capture"), dict) else {}
    checksums = capture.get("checksums") if isinstance(capture.get("checksums"), dict) else {}
    if not capture.get("capture_id") or len(checksums) != 8 or any(len(str(v or "")) != 64 for v in checksums.values()):
        return "price_capture_binding"
    return None


MODERNNCA_ARTIFACT_SCHEMA = "torch_modernnca_v1"
MODERNNCA_INPUT_CONTRACT = "modernnca-tabular-bank-v1"
MASTER_ARTIFACT_SCHEMA = "torch_master_v1"
MASTER_INPUT_CONTRACT = "master-panel28-t20-v1"
GNN_N_SEEDS = 3
GNN_ARTIFACT_SCHEMA_V1 = "torch_graphsage_ranker_v1"
GNN_ARTIFACT_SCHEMA_V2 = "torch_graphsage_ranker_v2"
GNN_SEED_AGGREGATION = "mean_raw"


def gnn_metadata_blocker(metadata: dict[str, Any], *, expected_model_name: str = "GNN") -> str | None:
    """Structural check of a 3-seed GNN artifact's metadata (ml-service gnn_training / Card #1050).

    Mirrors master_metadata_blocker for model_artifact_registry.py; never wired into
    model_serving_resolver.py (which would trigger an L3 re-pin).
    """
    import math

    metadata = metadata if isinstance(metadata, dict) else {}
    if metadata.get("artifact_schema") != GNN_ARTIFACT_SCHEMA_V2 or str(metadata.get("model_name") or "") != expected_model_name:
        return "artifact_schema"
    n_seeds = metadata.get("n_seeds")
    if isinstance(n_seeds, bool) or n_seeds != GNN_N_SEEDS:
        return "n_seeds"
    seeds = metadata.get("seeds")
    if (
        not isinstance(seeds, list)
        or len(seeds) != GNN_N_SEEDS
        or any(isinstance(s, bool) or not isinstance(s, int) for s in seeds)
        or len(set(seeds)) != GNN_N_SEEDS
    ):
        return "seeds"
    tparams = metadata.get("training_params") if isinstance(metadata.get("training_params"), dict) else {}
    if (
        isinstance(tparams.get("n_seeds"), bool)
        or tparams.get("n_seeds") != GNN_N_SEEDS
        or tparams.get("seeds") != seeds
        or tparams.get("seed") != seeds[0]
    ):
        return "training_params"
    ensemble = metadata.get("seed_ensemble") if isinstance(metadata.get("seed_ensemble"), dict) else {}
    cs_stds = ensemble.get("per_seed_cross_sectional_std")
    if (
        isinstance(ensemble.get("n_seeds"), bool)
        or ensemble.get("n_seeds") != GNN_N_SEEDS
        or ensemble.get("seeds") != seeds
        or ensemble.get("aggregation") != GNN_SEED_AGGREGATION
        or not isinstance(cs_stds, list)
        or len(cs_stds) != GNN_N_SEEDS
        or any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(float(v)) for v in cs_stds)
    ):
        return "seed_ensemble"
    return None


def modernnca_metadata_blocker(metadata: dict[str, Any], *, expected_model_name: str = "ModernNCA") -> str | None:
    """Structural check of a ModernNCA / ModernNCA_MKT16O artifact's metadata (ml-service modernnca_training / D2)."""
    metadata = metadata if isinstance(metadata, dict) else {}
    if metadata.get("artifact_schema") != MODERNNCA_ARTIFACT_SCHEMA or str(metadata.get("model_name") or "") != expected_model_name:
        return "artifact_schema"
    if metadata.get("input_contract_version") != MODERNNCA_INPUT_CONTRACT:
        return "input_contract"
    tcfg = metadata.get("transform_config") if isinstance(metadata.get("transform_config"), dict) else {}
    if not isinstance(tcfg.get("use_rg"), bool) or len(str(tcfg.get("pool_contract_sha256") or "")) != 64:
        return "transform_config"
    if expected_model_name == "ModernNCA_MKT16O" and str(tcfg.get("market_arm") or "") != "mkt16o":
        return "transform_config"
    if len(str(metadata.get("bank_sha256") or "")) != 64 or int(metadata.get("n_seeds") or 0) < 1:
        return "bank_binding"
    return None


def master_metadata_blocker(metadata: dict[str, Any], *, expected_model_name: str = "MASTER") -> str | None:
    """Structural check of a MASTER / MASTER_RESID3 (P & O) artifact's metadata (ml-service master_training / D3)."""
    metadata = metadata if isinstance(metadata, dict) else {}
    if metadata.get("artifact_schema") != MASTER_ARTIFACT_SCHEMA or str(metadata.get("model_name") or "") != expected_model_name:
        return "artifact_schema"
    if metadata.get("input_contract_version") != MASTER_INPUT_CONTRACT:
        return "input_contract"
    channels = metadata.get("channels")
    if not isinstance(channels, list) or len(channels) != 28 or int(metadata.get("seq_len") or 0) != 20:
        return "channel_contract"
    expected_pair = {
        "MASTER": ("mkt16", "5d"),
        "MASTER_RESID3": ("mkt16", "resid3"),
        "MASTER_MKT16O": ("mkt16o", "5d"),
        "MASTER_RESID3_MKT16O": ("mkt16o", "resid3"),
    }.get(expected_model_name)
    if expected_pair is not None:
        if (metadata.get("gate_mode"), metadata.get("target")) != expected_pair:
            return "config_contract"
    elif metadata.get("gate_mode") not in ("mkt16", "mkt16o", "none") or metadata.get("target") not in ("5d", "resid3"):
        return "config_contract"
    if int(metadata.get("n_seeds") or 0) < 1:
        return "seeds"
    return None


def challenger_profiles(*, execution_profile: str | None = None,
                        schema_version: str = MODEL_PROFILE_SCHEMA_VERSION) -> dict[str, dict[str, Any]]:
    """{alias: profile} for the servable challengers of a profile schema; only R33 has them.

    The fold OOF trained the alias on its base family's payload plus the arm (modal_app fold
    challenger slot); the full-fit uses the same payload, so the served model is the validated one."""
    if schema_version != R33_PROFILE:
        return {}
    from services.alpha_model_roster import R33_CHALLENGER_BASE, R33_CHALLENGER_MODELS, R33_VARIANT_CHALLENGER_BASE
    base = model_profiles(execution_profile=execution_profile, schema_version=schema_version)
    out: dict[str, dict[str, Any]] = {}
    for alias in R33_CHALLENGER_MODELS:
        family, arm = R33_CHALLENGER_BASE[alias]
        if family not in base:
            continue
        profile = copy.deepcopy(base[family])
        if alias in R33_VARIANT_CHALLENGER_BASE:
            # The base family's own payload (feature release, count) plus the data transform.
            transform = VARIANT_DATA_TRANSFORMS[arm]
            profile["runtime"].update(challenger_base=family, data_variant=arm)
            profile["payload_config"].update(challenger_model=family, oof_model_alias=alias, data_transform=transform)
            profile["required_effective_config"].update(data_transform=transform)
            if family in {"LightGBM", "ExtraTrees"}:
                profile["required_effective_config"]["feature_count"] = VARIANT_FEATURE_COUNTS[arm]
            if family == "ModernNCA" and arm == "mkt16o":
                profile["payload_config"].update(variant_market_arm="mkt16o")
                profile["required_effective_config"].update(variant_market_arm="mkt16o")
            if family == "MASTER":
                _master_cfg = {
                    "resid3": ("mkt16", "resid3"),
                    "mkt16o": ("mkt16o", "5d"),
                    "resid3_mkt16o": ("mkt16o", "resid3"),
                }.get(arm)
                if _master_cfg is not None:
                    gm, tm = _master_cfg
                    profile["payload_config"].update(target_mode=tm, gate_mode=gm)
                    profile["required_effective_config"].update(target=tm, gate_mode=gm)
            out[alias] = profile
            continue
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


def _legacy_r33_gnn_profile(*, execution_profile: str | None = None) -> dict[str, Any]:
    """Explicit pre-#1050 single-seed R33 GNN profile, used ONLY to verify legacy attestations."""
    legacy = copy.deepcopy(model_profile("GNN", execution_profile=execution_profile, schema_version=R33_PROFILE))
    legacy["payload_config"].pop("n_seeds", None)
    legacy["required_effective_config"].pop("n_seeds", None)
    return legacy


def accepted_model_profiles_for_attestation(
    model_name: str,
    *,
    execution_profile: str | None = None,
    schema_version: str = MODEL_PROFILE_SCHEMA_VERSION,
) -> list[dict[str, Any]]:
    """Explicit allowlist of accepted profiles when validating an artifact attestation.

    New contracts always emit ONLY `model_profile(...)`. For R33 GNN attestations,
    verification explicitly accepts either the new 3-seed profile or the pre-#1050
    single-seed profile so historical/rollback artifacts remain verifiable.
    """
    current = model_profile(model_name, execution_profile=execution_profile, schema_version=schema_version)
    if str(model_name or "").strip() == "GNN" and schema_version == R33_PROFILE:
        return [current, _legacy_r33_gnn_profile(execution_profile=execution_profile)]
    return [current]


def is_legacy_r33_gnn_attestation(attestation: dict[str, Any]) -> bool:
    """Return True iff `attestation` matches the explicit pre-#1050 single-seed R33 GNN profile."""
    if not isinstance(attestation, dict):
        return False
    if str(attestation.get("model_name") or "") != "GNN":
        return False
    if attestation.get("model_profile_schema_version") != R33_PROFILE:
        return False
    try:
        legacy = _legacy_r33_gnn_profile(execution_profile=attestation.get("execution_profile"))
    except ValueError:
        return False
    return dict(attestation.get("model_profile") or {}) == legacy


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
    expected = model_profiles(execution_profile=execution_profile, schema_version=schema_version)
    if profiles == expected:
        return profiles
    # An R33 contract built for any valid R33_COHORT_MODEL_SETS subset (7-family, 8-family,
    # 8+ModernNCA, 8+MASTER, or 10-family) stays valid; any other difference raises.
    if schema_version == R33_PROFILE:
        from services.alpha_model_roster import R33_COHORT_MODEL_SETS
        for cohort_set in R33_COHORT_MODEL_SETS:
            if set(cohort_set) <= set(expected) and profiles == {k: expected[k] for k in cohort_set}:
                return profiles
    raise ValueError("release_model_profiles_mismatch")
