"""Ephemeral Modal serving loader for G-C2 (#704) and D7 (#726) — NEVER deploys, hard budget caps in code.

Implements SPEC §5.3 G-C2, V3 table (#1-#18 incl. ExtraTrees_MKT16O & ExtraTrees_MKT18O), Wei D7,
board#888, and CR r1 fixes (F1 & S1):
- Ephemeral execution ONLY (`with app.run():`): NEVER calls `app.deploy()`, NEVER touches prod app.
- Distinct Modal function registrations for CPU (`load_serving_cpu`) and GPU (`load_serving_gpu`) so
  Modal never emits function name collisions or overrides CPU with GPU.
- Sends actual artifact bytes and metadata bytes into the container (failing closed locally if either
  file is missing/unreadable before spending $0.01), loads the artifact via live SHA serving loaders
  (`load_tree_artifact_with_health` / `load_extratrees_npz` / `load_torch_checkpoint_safe(weights_only=True)` /
  `load_nf_artifact_safe` / live family serving modules), executes a REAL forward pass on the fixed
  serving fixture, and extracts V3 invariants directly from the loaded object and metadata.
- Fail-closed validation of remote return: missing/false `loaded_ok`, missing/invalid/non-finite
  `forward_output`, or missing/non-positive `elapsed_s` raises immediately.
- Actual cost is ALWAYS computed from real `elapsed_s` × Modal billing rate (SPEC V4: L4 $1.12/h,
  CPU $0.29/h; taking `max` with any explicit metered billing telemetry) — NEVER substitutes pre-call
  estimated cost for actual spend.
- Hard, unbypassable USD budget caps enforced in code:
    * Card `#704` (C10 G-C2): US$1.00 (`BUDGET_CAP_704_USD = 1.00`)
    * Card `#726` (D7):       US$3.30 (`BUDGET_CAP_726_USD = 3.30`, Wei 2026-12-27)
- Verifies `modal_app.py` `Image.from_id(...)` matches `scripts/r33_colab/env/lock/lock_receipt.json`.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timezone
import gzip
import hashlib
import json
import math
from pathlib import Path
import sys
import tempfile
from typing import Any, Mapping, Sequence

import numpy as np

from scripts.r33_colab.runner.runner import (
    extract_modal_image_id,
    load_lock_receipt_image_id,
)

from .common import (
    default_repo_root,
    load_json_strict,
    parse_candidate_list,
    sanitize_report_payload,
)
from .modal_container_worker import (
    MIN_SERVING_FIXTURE_ROWS,
    _compute_rank_scores,
    _extract_v3_invariants_from_loaded,
    _infer_timexer_variant,
    _load_serving_in_modal_container,
    _load_serving_in_modal_cpu,
    _load_serving_in_modal_gpu,
    _resolve_fixture_keys_and_matrix,
    _resolve_fixture_scope,
    _resolve_tabular_matrix,
    _run_controller_metadata_blocker,
    _run_nf_serving_forward,
    _run_serving_artifact_block_reason,
    _run_torch_serving_forward,
    _verify_official_flow_metadata,
    _verify_variant_challenger_receipt,
    extract_alias_expected_symbols,
    symbols_sha256,
)

# Hard USD budget caps per Wei D7 / board#888 (NOT overridable upward).
BUDGET_CAP_704_USD: float = 1.00
BUDGET_CAP_726_USD: float = 3.30  # Wei 2026-12-27 (was 2.00)
CARD_BUDGET_CAPS_USD: Mapping[str, float] = {
    "704": BUDGET_CAP_704_USD,
    "726": BUDGET_CAP_726_USD,
}

# Conservative Modal hourly billing rates from SPEC V4 (used to compute actual cost from elapsed_s).
MODAL_L4_GPU_USD_PER_HOUR: float = 1.12
MODAL_CPU_USD_PER_HOUR: float = 0.29

# Supported Modal GPU types (default L4 for formal serving; conservative upper-bound hourly rates).
DEFAULT_MODAL_GPU_TYPE: str = "L4"
MODAL_GPU_HOURLY_RATES_USD: Mapping[str, float] = {
    "L4": MODAL_L4_GPU_USD_PER_HOUR,
    "A10": 1.54,
    "A100": 3.50,
    "A100-40GB": 2.94,
    "A100-80GB": 3.50,
}
ALLOWED_MODAL_GPU_TYPES: tuple[str, ...] = tuple(MODAL_GPU_HOURLY_RATES_USD.keys())

# Per-alias payload slicing & ephemeral Modal Volume transport for large payloads (e.g. TimeXer ~412 MB).
EPHEMERAL_PAYLOAD_MOUNT: str = "/mnt/r33-ephemeral-payload"
DEFAULT_RPC_PAYLOAD_MAX_BYTES: int = 4 * 1024 * 1024  # 4 MiB
_HEAVY_FIXTURE_DATA_KEYS: frozenset[str] = frozenset({
    "features",
    "timexer_inputs",
    "histories",
    "feature_histories",
    "nf_dataframe",
    "series_list",
    "serving_window",
    "x_seq",
    "payloads",
    "alstm_payloads",
})

# Pre-call conservative admission estimates (used ONLY for pre-flight cap gate, NEVER recorded as actual spend).
DEFAULT_GPU_LOAD_ESTIMATE_USD: float = 0.04
DEFAULT_CPU_LOAD_ESTIMATE_USD: float = 0.01

# Hard per-call timeout given to Modal; a call can never bill more function time than this.
MODAL_CALL_TIMEOUT_S: int = 300
# TimeXer's real fixture peaks at ~4 GB in the container; same request as the prod L4 function.
MODAL_CONTAINER_MEMORY_MIB: int = 8192
SPEND_LEDGER_FILENAME: str = "modal_spend_ledger.json"

EPHEMERAL_APP_NAME_PREFIX = "stockvision-r33-ephemeral-loader"
CPU_FUNCTION_NAME = "load_serving_cpu"
GPU_FUNCTION_NAME = "load_serving_gpu"


class BudgetCapExceededError(RuntimeError):
    """Raised fail-closed whenever requested or cumulative Modal cost exceeds the hard card cap."""


class UnknownModelTypeError(ValueError):
    """Raised fail-closed when a requested alias is not in the recognized V3/D7 model type catalog."""


class EphemeralOnlyViolationError(RuntimeError):
    """Raised fail-closed if any deployment attempt or non-ephemeral mode is detected."""


@dataclass(frozen=True)
class ModelTypeSpec:
    """Release artifact type definition aligned with SPEC V3 table (#1-#18)."""

    v3_row: int
    canonical_alias: str
    release_type: str
    base_family: str
    artifact_ext: str
    requires_gpu: bool
    r0_alias: str | None = None
    expected_feature_count: int | None = None
    requires_modernnca_checks: bool = False
    requires_master_checks: bool = False
    requires_master_resid3_checks: bool = False
    requires_rg_transform_checks: bool = False
    requires_h20_checks: bool = False
    requires_official_flow_checks: bool = False

    @property
    def requires_controller_metadata_blocker(self) -> bool:
        """True iff serving_resolver enforces a controller `*_metadata_blocker` for this model type (CR r5 F4)."""
        return (
            self.canonical_alias in {"ALSTM", "ModernNCA", "MASTER"}
            or self.canonical_alias != self.base_family
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "v3_row": self.v3_row,
            "canonical_alias": self.canonical_alias,
            "release_type": self.release_type,
            "base_family": self.base_family,
            "artifact_ext": self.artifact_ext,
            "requires_gpu": self.requires_gpu,
            "r0_alias": self.r0_alias,
            "expected_feature_count": self.expected_feature_count,
        }


# Complete SPEC V3 table (#1-#18; row #18 covers BOTH ExtraTrees_MKT16O (145) & ExtraTrees_MKT18O (147) per S1).
V3_MODEL_SPECS: tuple[ModelTypeSpec, ...] = (
    # #1-#8: Existing 8 formal families
    ModelTypeSpec(1, "LightGBM", "family_tree", "LightGBM", ".txt", False),
    ModelTypeSpec(2, "ExtraTrees", "family_tree", "ExtraTrees", ".npz", False),
    ModelTypeSpec(3, "TabM", "family_torch", "TabM", ".pt", True),
    ModelTypeSpec(4, "GNN", "family_torch", "GNN", ".pt", True),
    ModelTypeSpec(5, "TimeXer", "family_torch_seq", "TimeXer", ".pt", True),
    ModelTypeSpec(6, "PatchTST", "family_nf", "PatchTST", ".zip", True),
    ModelTypeSpec(7, "iTransformer", "family_nf", "iTransformer", ".zip", True),
    ModelTypeSpec(8, "ALSTM", "family_torch_alpha360", "ALSTM", ".pt", True),
    # #9-#11: Existing release challenger / variant types
    ModelTypeSpec(9, "ExtraTrees_MKT16", "tree_market_challenger", "ExtraTrees", ".npz", False),
    ModelTypeSpec(10, "TabM_MKT9", "tabm_market_challenger", "TabM", ".pt", True),
    ModelTypeSpec(11, "LightGBM_NOETF", "variant_exclude_etf", "LightGBM", ".txt", False),
    # #12-#18: (b) + PR-2a new formal families & variants (SPEC V3)
    ModelTypeSpec(
        12,
        "ModernNCA",
        "family_modernnca",
        "ModernNCA",
        ".pt",
        True,
        r0_alias="ModernNCA_CHIPFUNDM",
        requires_modernnca_checks=True,
    ),
    ModelTypeSpec(
        13,
        "MASTER",
        "family_master_5d",
        "MASTER",
        ".pt",
        True,
        r0_alias="MASTER_MKT16_5D",
        requires_master_checks=True,
    ),
    ModelTypeSpec(
        14,
        "MASTER_RESID3",
        "variant_label_resid3_master",
        "MASTER",
        ".pt",
        True,
        r0_alias="MASTER_MKT16_RESID3",
        requires_master_checks=True,
        requires_master_resid3_checks=True,
    ),
    ModelTypeSpec(
        15,
        "LightGBM_NOTECH",
        "variant_notech38_rg",
        "LightGBM",
        ".txt",
        False,
        r0_alias="LightGBM_NOTECHM_RG",
        requires_rg_transform_checks=True,
    ),
    ModelTypeSpec(
        16,
        "LightGBM_CHIPFUND",
        "variant_chipfund21_rg",
        "LightGBM",
        ".txt",
        False,
        r0_alias="LightGBM_CHIPFUNDM_RG",
        requires_rg_transform_checks=True,
    ),
    ModelTypeSpec(
        17,
        "LightGBM_H20",
        "variant_h20_all131_rg",
        "LightGBM",
        ".txt",
        False,
        r0_alias="LightGBM_H20M_RG",
        requires_rg_transform_checks=True,
        requires_h20_checks=True,
    ),
    ModelTypeSpec(
        18,
        "ExtraTrees_MKT16O",
        "tree_market_challenger_official_flow",
        "ExtraTrees",
        ".npz",
        False,
        expected_feature_count=145,
        requires_official_flow_checks=True,
    ),
    ModelTypeSpec(
        18,
        "ExtraTrees_MKT18O",
        "tree_market_challenger_official_flow",
        "ExtraTrees",
        ".npz",
        False,
        expected_feature_count=147,
        requires_official_flow_checks=True,
    ),
)

# Additional recognized aliases (existing market challengers + D7/PR-2b 12/27-12/29 candidates).
_ADDITIONAL_RECOGNIZED_SPECS: tuple[ModelTypeSpec, ...] = (
    ModelTypeSpec(9, "LightGBM_MKT0", "tree_market_challenger", "LightGBM", ".txt", False),
    ModelTypeSpec(9, "ExtraTrees_MKT0", "tree_market_challenger", "ExtraTrees", ".npz", False),
    ModelTypeSpec(9, "ExtraTrees_MKT9", "tree_market_challenger", "ExtraTrees", ".npz", False),
    ModelTypeSpec(9, "ExtraTrees_MKT18", "tree_market_challenger", "ExtraTrees", ".npz", False),
    ModelTypeSpec(9, "LightGBM_MKT16", "tree_market_challenger", "LightGBM", ".txt", False),
    ModelTypeSpec(10, "TabM_MKT16", "tabm_market_challenger", "TabM", ".pt", True),
    ModelTypeSpec(8, "ALSTM_MKT16", "alstm_market_challenger", "ALSTM", ".pt", True),
    # 12/27-12/29 D7 / PR-2b official_flow extensions & #805 conditional reversal
    ModelTypeSpec(12, "ModernNCA_MKT16O", "family_modernnca_official_flow", "ModernNCA", ".pt", True, requires_modernnca_checks=True, requires_official_flow_checks=True),
    ModelTypeSpec(13, "MASTER_MKT16O", "family_master_official_flow", "MASTER", ".pt", True, requires_master_checks=True, requires_official_flow_checks=True),
    ModelTypeSpec(14, "MASTER_RESID3_MKT16O", "variant_label_resid3_official_flow", "MASTER", ".pt", True, requires_master_checks=True, requires_master_resid3_checks=True, requires_official_flow_checks=True),
    ModelTypeSpec(15, "LightGBM_NOTECH_MKT16O", "variant_notech38_rg_official_flow", "LightGBM", ".txt", False, requires_rg_transform_checks=True, requires_official_flow_checks=True),
    ModelTypeSpec(16, "LightGBM_CHIPFUND_MKT16O", "variant_chipfund21_rg_official_flow", "LightGBM", ".txt", False, requires_rg_transform_checks=True, requires_official_flow_checks=True),
    ModelTypeSpec(17, "LightGBM_H20_MKT16O", "variant_h20_all131_rg_official_flow", "LightGBM", ".txt", False, requires_rg_transform_checks=True, requires_h20_checks=True, requires_official_flow_checks=True),
    ModelTypeSpec(11, "LightGBM_NOETF_CRASH", "variant_conditional_reversal", "LightGBM", ".txt", False),
)

# All 19 canonical aliases across SPEC V3 rows #1-#18 (row #18 includes both 16O and 18O per S1).
V3_REQUIRED_ALIASES: tuple[str, ...] = tuple(spec.canonical_alias for spec in V3_MODEL_SPECS)
V3_DEFAULT_18_ALIASES: tuple[str, ...] = V3_REQUIRED_ALIASES

# Required new-type lists for D7 (#726):
# - v3-new: (b) + PR-2a new types (V3 rows #12-#18, 8 aliases)
# - dec29-new: PR-2b (6 official_flow) + #805 conditional reversal (7 aliases)
D7_REQUIRED_NEW_ALIASES: tuple[str, ...] = tuple(
    spec.canonical_alias for spec in V3_MODEL_SPECS if spec.v3_row >= 12
)
D7_DEC29_NEW_ALIASES: tuple[str, ...] = (
    "ModernNCA_MKT16O",
    "MASTER_MKT16O",
    "MASTER_RESID3_MKT16O",
    "LightGBM_NOTECH_MKT16O",
    "LightGBM_CHIPFUND_MKT16O",
    "LightGBM_H20_MKT16O",
    "LightGBM_NOETF_CRASH",
)

KNOWN_MODEL_TYPE_SPECS: dict[str, ModelTypeSpec] = {}
for _spec in (*V3_MODEL_SPECS, *_ADDITIONAL_RECOGNIZED_SPECS):
    KNOWN_MODEL_TYPE_SPECS[_spec.canonical_alias] = _spec
    if _spec.r0_alias:
        KNOWN_MODEL_TYPE_SPECS[_spec.r0_alias] = _spec


def resolve_model_type_spec(alias: str) -> ModelTypeSpec:
    """Resolve an alias to its ModelTypeSpec or raise `UnknownModelTypeError` fail-closed."""
    clean = str(alias or "").strip()
    if not clean or clean not in KNOWN_MODEL_TYPE_SPECS:
        raise UnknownModelTypeError(f"unknown_model_type:{alias!r}")
    return KNOWN_MODEL_TYPE_SPECS[clean]


def resolve_hard_budget_cap(card_id: str, *, max_budget_usd: float | None = None) -> float:
    """Enforce hard USD budget cap (`#704` = $1.00, `#726` = $3.30); overrides may only tighten."""
    clean_card = str(card_id or "").strip().lstrip("#")
    if clean_card not in CARD_BUDGET_CAPS_USD:
        raise BudgetCapExceededError(
            f"unknown_budget_card:{card_id!r}:allowed={sorted(CARD_BUDGET_CAPS_USD)}"
        )
    hard_cap = float(CARD_BUDGET_CAPS_USD[clean_card])
    if max_budget_usd is not None:
        req = float(max_budget_usd)
        if not math.isfinite(req) or req <= 0.0:
            raise BudgetCapExceededError(f"invalid_max_budget_usd:{max_budget_usd!r}")
        if req > hard_cap + 1e-9:
            raise BudgetCapExceededError(
                f"budget_override_exceeds_hard_cap:card={clean_card}:requested={req}:hard_cap={hard_cap}"
            )
        return req
    return hard_cap


def resolve_modal_gpu_type(gpu_type: str | None) -> str:
    """Validate and canonicalize Modal GPU type (default `L4` for formal serving; fail-closed on invalid)."""
    if gpu_type is None:
        return DEFAULT_MODAL_GPU_TYPE
    if not isinstance(gpu_type, str):
        raise ValueError(f"invalid_gpu_type:{gpu_type!r}:allowed={list(ALLOWED_MODAL_GPU_TYPES)}")
    clean = gpu_type.strip()
    if not clean:
        raise ValueError(f"invalid_gpu_type:{gpu_type!r}:allowed={list(ALLOWED_MODAL_GPU_TYPES)}")
    canonical_lookup = {name.upper(): name for name in ALLOWED_MODAL_GPU_TYPES}
    matched = canonical_lookup.get(clean.upper())
    if matched is None:
        raise ValueError(f"invalid_gpu_type:{gpu_type!r}:allowed={list(ALLOWED_MODAL_GPU_TYPES)}")
    return matched


def validate_prior_spent_usd(
    prior_spent_usd: float,
    *,
    hard_cap_usd: float,
    card_id: str,
) -> float:
    """Validate prior cumulative USD spend against the unoverridable card hard cap (fail-closed)."""
    if isinstance(prior_spent_usd, bool) or not isinstance(prior_spent_usd, (int, float)):
        raise BudgetCapExceededError(f"invalid_prior_spent_usd:{prior_spent_usd!r}")
    val = float(prior_spent_usd)
    if not math.isfinite(val) or val < 0.0:
        raise BudgetCapExceededError(f"invalid_prior_spent_usd:{prior_spent_usd!r}")
    rounded = round(val, 6)
    if rounded > hard_cap_usd + 1e-9:
        raise BudgetCapExceededError(
            f"prior_spent_exceeds_hard_cap:card={card_id}:prior_spent={rounded}:cap={hard_cap_usd}"
        )
    return rounded


def compute_modal_cost_usd(
    *,
    elapsed_s: float,
    requires_gpu: bool,
    gpu_type: str = DEFAULT_MODAL_GPU_TYPE,
) -> float:
    """Compute actual USD cost from real container elapsed seconds using conservative hourly rates."""
    secs = float(elapsed_s)
    if not math.isfinite(secs) or secs <= 0.0:
        raise ValueError(f"invalid_elapsed_s_for_billing:{elapsed_s!r}")
    if requires_gpu:
        resolved_gpu = resolve_modal_gpu_type(gpu_type)
        hourly_rate = MODAL_GPU_HOURLY_RATES_USD[resolved_gpu]
    else:
        hourly_rate = MODAL_CPU_USD_PER_HOUR
    return round(max(1e-6, (secs / 3600.0) * hourly_rate), 6)


def worst_case_call_cost_usd(*, requires_gpu: bool, gpu_type: str = DEFAULT_MODAL_GPU_TYPE) -> float:
    """Cost of one call that runs until the Modal timeout (what the pre-call cap gate must assume)."""
    return compute_modal_cost_usd(elapsed_s=MODAL_CALL_TIMEOUT_S, requires_gpu=requires_gpu, gpu_type=gpu_type)


def resolve_verified_image_id(
    *,
    repo_root: Path | None = None,
    explicit_image_id: str | None = None,
) -> str:
    """Read `Image.from_id(...)` from `ml-service/modal_app.py` and verify it matches lock receipt."""
    root = Path(repo_root).resolve() if repo_root is not None else default_repo_root()
    modal_app_path = root / "ml-service" / "modal_app.py"
    lock_receipt_path = root / "scripts" / "r33_colab" / "env" / "lock" / "lock_receipt.json"
    if not modal_app_path.is_file():
        raise ValueError(f"missing_file:modal_app:{modal_app_path}")
    if not lock_receipt_path.is_file():
        raise ValueError(f"missing_file:lock_receipt:{lock_receipt_path}")

    app_image_id = extract_modal_image_id(modal_app_path.read_text(encoding="utf-8"))
    lock_image_id = load_lock_receipt_image_id(lock_receipt_path)
    if app_image_id != lock_image_id:
        raise ValueError(
            f"modal_image_id_lock_mismatch:modal_app={app_image_id}:lock_receipt={lock_image_id}"
        )
    if explicit_image_id is not None and str(explicit_image_id).strip():
        clean_explicit = str(explicit_image_id).strip()
        if clean_explicit != lock_image_id:
            raise ValueError(
                f"explicit_image_id_lock_mismatch:explicit={clean_explicit}:lock_receipt={lock_image_id}"
            )
    return lock_image_id


def build_modal_image_mounts(repo_root: Path) -> tuple[tuple[Path, str], ...]:
    """Return prod-aligned Modal local-dir mounts (`services`, `data/feature_registry`, `app` last)."""
    root = Path(repo_root).resolve()
    return (
        (root / "ml-controller" / "services", "/root/services"),
        (root / "data" / "feature_registry", "/root/data/feature_registry"),
        (root / "ml-service" / "app", "/root/app"),  # must be last, matching ml-service/modal_app.py
    )


def _validate_remote_forward_output(
    forward_payload: Any,
    *,
    alias: str,
    expected_rows: int,
    expected_symbols: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Fail-closed validation of remote container `forward_output` before writing to disk."""
    if not isinstance(forward_payload, dict):
        raise ValueError(f"modal_forward_output_missing:{alias}")
    raw = forward_payload.get("raw_scores")
    if not isinstance(raw, list) or len(raw) != expected_rows or len(raw) < MIN_SERVING_FIXTURE_ROWS:
        raise ValueError(
            f"modal_forward_output_row_count_invalid:{alias}:actual={len(raw) if isinstance(raw, list) else None}:expected={expected_rows}"
        )
    arr = np.asarray(raw, dtype=np.float64)
    if not bool(np.all(np.isfinite(arr))):
        raise ValueError(f"modal_forward_output_non_finite:{alias}")
    observed_symbols: list[str]
    if "dates" in forward_payload and "symbols" in forward_payload:
        if len(forward_payload["dates"]) != expected_rows or len(forward_payload["symbols"]) != expected_rows:
            raise ValueError(f"modal_forward_output_key_length_mismatch:{alias}")
        observed_symbols = [str(s or "").strip() for s in forward_payload["symbols"]]
    elif "keys" in forward_payload:
        if len(forward_payload["keys"]) != expected_rows:
            raise ValueError(f"modal_forward_output_key_length_mismatch:{alias}")
        observed_symbols = [
            str(k[1] if isinstance(k, (list, tuple)) and len(k) >= 2 else k).strip()
            for k in forward_payload["keys"]
        ]
    else:
        raise ValueError(f"modal_forward_output_keys_missing:{alias}")

    if any(not s for s in observed_symbols):
        raise ValueError(f"modal_forward_output_blank_symbol:{alias}")
    if len(set(observed_symbols)) != len(observed_symbols):
        raise ValueError(f"modal_forward_output_duplicate_symbols:{alias}")
    if expected_symbols is not None:
        exp_set = {str(s).strip() for s in expected_symbols}
        obs_set = set(observed_symbols)
        if obs_set != exp_set or len(observed_symbols) != len(expected_symbols):
            raise ValueError(
                f"modal_forward_output_symbol_set_mismatch:{alias}:"
                f"missing={len(exp_set - obs_set)}:extra={len(obs_set - exp_set)}"
            )
    return forward_payload


def slice_fixture_for_alias(
    serving_fixture: Mapping[str, Any],
    alias: str,
    *,
    base_dir: Path | None = None,
) -> dict[str, Any]:
    """Extract ONLY the fixture slice needed by `alias` (never other models' `by_alias` blobs)."""
    if not isinstance(serving_fixture, Mapping) or not serving_fixture:
        raise ValueError(f"serving_fixture_empty:{alias}")

    by_alias = serving_fixture.get("by_alias")
    scoped_raw = (
        by_alias.get(alias)
        if isinstance(by_alias, Mapping) and isinstance(by_alias.get(alias), Mapping)
        else None
    )

    if scoped_raw is not None:
        scoped = dict(scoped_raw)
        # Optional external per-alias fixture path inside by_alias.<alias>.
        ext_path = scoped.get("fixture_path") or scoped.get("serving_fixture_path")
        if isinstance(ext_path, str) and ext_path.strip():
            if base_dir is None:
                raise ValueError(f"serving_fixture_external_path_without_base_dir:{alias}")
            fx_file = _resolve_input_file(base_dir, ext_path.strip(), alias=alias, label="alias_fixture")
            loaded_scoped = load_json_strict(fx_file, label=f"alias_fixture:{alias}")
            scoped = {**loaded_scoped, **{k: v for k, v in scoped.items() if k not in {"fixture_path", "serving_fixture_path"}}}

        scoped_syms_raw = (
            scoped.get("symbols")
            or scoped.get("keys")
            or (
                scoped.get("serving_window", {}).get("symbols")
                if isinstance(scoped.get("serving_window"), Mapping)
                else None
            )
            or (
                [p.get("symbol") or p.get("stock_id") for p in scoped["payloads"]]
                if isinstance(scoped.get("payloads"), list) and scoped.get("payloads")
                else None
            )
        )
        scoped_has_syms = isinstance(scoped_syms_raw, list) and len(scoped_syms_raw) > 0
        scoped_has_data = any(scoped.get(k) is not None for k in _HEAVY_FIXTURE_DATA_KEYS)

        sliced: dict[str, Any] = {}
        for k, v in serving_fixture.items():
            if k == "by_alias" or k in scoped:
                continue
            if scoped_has_data and k in _HEAVY_FIXTURE_DATA_KEYS:
                continue
            if scoped_has_data and k == "feature_names" and scoped.get("features") is None:
                continue
            if scoped_has_syms and k in {"symbols", "keys"}:
                continue
            if scoped_has_syms and k == "dates":
                if (
                    scoped.get("dates") is None
                    and scoped.get("signal_date") is None
                    and scoped.get("as_of") is None
                    and serving_fixture.get("signal_date") is None
                    and serving_fixture.get("as_of") is None
                    and isinstance(v, list)
                    and v
                ):
                    sliced["as_of"] = str(v[0])[:10]
                continue
            sliced[k] = v

        sliced["by_alias"] = {alias: scoped}
        return sliced

    # Alias uses shared top-level fixture: drop `by_alias` completely so other models' data is never sent!
    return {k: v for k, v in serving_fixture.items() if k != "by_alias"}


def _safe_stage_slug(alias: str) -> str:
    cleaned = "".join(ch.lower() if ch.isalnum() else "_" for ch in str(alias))
    return cleaned.strip("_") or "model"


def _resolve_input_file(base_dir: Path, raw_path: str, *, alias: str, label: str) -> Path:
    candidate = Path(raw_path)
    resolved = candidate if candidate.is_absolute() else (base_dir / candidate)
    if not resolved.is_file():
        raise FileNotFoundError(f"missing_{label}_file:{alias}:{raw_path}")
    return resolved


def run_ephemeral_modal_load(
    *,
    input_dir: Path,
    output_dir: Path,
    card_id: str,
    candidates: Sequence[str] | None = None,
    max_budget_usd: float | None = None,
    prior_spent_usd: float = 0.0,
    gpu_type: str = DEFAULT_MODAL_GPU_TYPE,
    rpc_payload_max_bytes: int = DEFAULT_RPC_PAYLOAD_MAX_BYTES,
    explicit_image_id: str | None = None,
    live_sha: str | None = None,
    cohort_id: str | None = None,
    run_key: str | None = None,
    repo_root: Path | None = None,
    modal_module: Any | None = None,
) -> dict[str, Any]:
    """Execute ephemeral Modal serving load for each requested artifact type under hard USD cap.

    NEVER calls `app.deploy()`. Uses `with app.run():` strictly as an ephemeral session.
    When `modal_module` is supplied (tests), ZERO real `modal` import or network calls occur.

    Expected input layout under `input_dir`:
    - `load_manifest.json`: `{ "artifacts": { "<alias>": { "artifact_path": "...", "metadata_path": "...",
      "estimated_cost_usd": 0.03 } }, "serving_fixture": { "as_of": "...", "symbols": [...],
      "by_alias": { "<alias>": { "symbols": [...], ... } } } }`
    """
    hard_cap_usd = resolve_hard_budget_cap(card_id, max_budget_usd=max_budget_usd)
    prior_spent = validate_prior_spent_usd(prior_spent_usd, hard_cap_usd=hard_cap_usd, card_id=card_id)
    resolved_gpu_type = resolve_modal_gpu_type(gpu_type)
    if isinstance(rpc_payload_max_bytes, bool) or not isinstance(rpc_payload_max_bytes, int) or rpc_payload_max_bytes < 0:
        raise ValueError(f"invalid_rpc_payload_max_bytes:{rpc_payload_max_bytes!r}")

    base = Path(input_dir)
    out = Path(output_dir)
    if not base.is_dir():
        raise ValueError(f"missing_input_dir:{base}")

    manifest_doc = load_json_strict(base / "load_manifest.json", label="load_manifest")
    artifacts_map = manifest_doc.get("artifacts")
    if not isinstance(artifacts_map, dict) or not artifacts_map:
        raise ValueError("load_manifest_artifacts_missing")

    serving_fixture = manifest_doc.get("serving_fixture")
    if serving_fixture is None and manifest_doc.get("serving_fixture_path"):
        fx_file = _resolve_input_file(base, str(manifest_doc["serving_fixture_path"]), alias="fixture", label="serving_fixture")
        serving_fixture = load_json_strict(fx_file, label="serving_fixture")
    if not isinstance(serving_fixture, dict) or not serving_fixture:
        raise ValueError("load_manifest_serving_fixture_missing")

    target_aliases = tuple(candidates) if candidates is not None else V3_REQUIRED_ALIASES
    if not target_aliases:
        raise ValueError("candidate_list_empty")

    # Receipts without a code SHA are rejected by `check_gc2_d7`; stop here, before any spend.
    resolved_live_sha = str(live_sha or manifest_doc.get("live_sha") or "").strip().lower()
    if len(resolved_live_sha) != 40 or any(ch not in "0123456789abcdef" for ch in resolved_live_sha):
        raise ValueError(f"live_sha_missing_or_invalid:{resolved_live_sha or '<missing>'}")
    # One output dir per run: a second run would overwrite the first run's receipts and spend record.
    for stale_name in ("modal_load_receipts.json", SPEND_LEDGER_FILENAME):
        if (out / stale_name).exists():
            raise ValueError(f"output_dir_already_used:{stale_name}")

    # Fail-closed validation of ALL aliases, artifact files, metadata files, and per-alias fixtures
    # BEFORE touching Modal or spending $0.01.
    resolved_items: list[tuple[ModelTypeSpec, dict[str, Any]]] = []
    for alias in target_aliases:
        spec = resolve_model_type_spec(alias)
        entry = artifacts_map.get(alias)
        if not isinstance(entry, dict):
            raise ValueError(f"missing_artifact_entry_in_load_manifest:{alias}")
        art_path_raw = str(entry.get("artifact_path") or "").strip()
        meta_path_raw = str(entry.get("metadata_path") or "").strip()
        if not art_path_raw or not meta_path_raw:
            raise ValueError(f"incomplete_artifact_entry:{alias}")

        art_file = _resolve_input_file(base, art_path_raw, alias=alias, label="artifact")
        meta_file = _resolve_input_file(base, meta_path_raw, alias=alias, label="metadata")
        art_bytes = art_file.read_bytes()
        meta_bytes = meta_file.read_bytes()
        if not art_bytes:
            raise ValueError(f"empty_artifact_file:{alias}:{art_path_raw}")
        # Validate metadata JSON syntax locally before shipping.
        parsed_meta = json.loads(meta_bytes.decode("utf-8").lstrip("\ufeff"))
        if not isinstance(parsed_meta, dict):
            raise ValueError(f"metadata_not_json_object:{alias}")

        alias_fixture_slice = slice_fixture_for_alias(serving_fixture, alias, base_dir=base)
        alias_expected_symbols = extract_alias_expected_symbols(alias_fixture_slice, alias)
        alias_expected_sha = symbols_sha256(alias_expected_symbols)
        fixture_json_bytes = json.dumps(alias_fixture_slice, separators=(",", ":")).encode("utf-8")
        fixture_payload_bytes = len(fixture_json_bytes)
        fixture_via_volume = fixture_payload_bytes > rpc_payload_max_bytes
        artifact_via_volume = len(art_bytes) > rpc_payload_max_bytes

        est_cost = float(
            entry.get("estimated_cost_usd")
            if entry.get("estimated_cost_usd") is not None
            else (DEFAULT_GPU_LOAD_ESTIMATE_USD if spec.requires_gpu else DEFAULT_CPU_LOAD_ESTIMATE_USD)
        )
        if not math.isfinite(est_cost) or est_cost < 0.0:
            raise ValueError(f"invalid_estimated_cost_usd:{alias}:{est_cost}")

        item_record: dict[str, Any] = {
            **entry,
            "alias": alias,
            "artifact_filename": art_file.name,
            "artifact_bytes": art_bytes,
            "artifact_sha256": hashlib.sha256(art_bytes).hexdigest(),
            "artifact_via_volume": artifact_via_volume,
            "metadata_bytes": meta_bytes,
            "estimated_cost_usd": est_cost,
            "expected_symbols": alias_expected_symbols,
            "expected_symbols_sha256": alias_expected_sha,
            "fixture_payload_bytes": fixture_payload_bytes,
            "fixture_via_volume": fixture_via_volume,
            "fixture_payload": None if fixture_via_volume else alias_fixture_slice,
            "_fixture_json_bytes": fixture_json_bytes if fixture_via_volume else None,
        }
        resolved_items.append((spec, item_record))

    image_id = resolve_verified_image_id(repo_root=repo_root, explicit_image_id=explicit_image_id)

    # Pre-flight cumulative total estimate check (fail-closed before creating an ephemeral Modal app).
    total_estimated = round(sum(item["estimated_cost_usd"] for _, item in resolved_items), 6)
    if prior_spent + total_estimated > hard_cap_usd + 1e-9:
        raise BudgetCapExceededError(
            f"estimated_cost_exceeds_hard_cap:card={card_id}:prior_spent={prior_spent}:"
            f"estimated={total_estimated}:cumulative_estimated={round(prior_spent + total_estimated, 6)}:cap={hard_cap_usd}"
        )

    largest_call = max(
        worst_case_call_cost_usd(requires_gpu=spec.requires_gpu, gpu_type=resolved_gpu_type) for spec, _ in resolved_items
    )
    if prior_spent + largest_call > hard_cap_usd + 1e-9:
        raise BudgetCapExceededError(
            f"worst_case_call_exceeds_hard_cap:card={card_id}:prior_spent={prior_spent}:"
            f"worst_case_call={largest_call}:cap={hard_cap_usd}"
        )

    if modal_module is None:
        import modal as _real_modal  # noqa: PLC0415

        modal_mod = _real_modal
    else:
        modal_mod = modal_module

    needs_volume = any(item["fixture_via_volume"] or item["artifact_via_volume"] for _, item in resolved_items)
    if needs_volume and not (hasattr(modal_mod, "Volume") and hasattr(modal_mod.Volume, "ephemeral")):
        raise RuntimeError(
            "modal_volume_unavailable_for_large_payload:payload_exceeds_rpc_limit_requires_modal_Volume_ephemeral"
        )

    root = Path(repo_root).resolve() if repo_root is not None else default_repo_root()
    app_name = f"{EPHEMERAL_APP_NAME_PREFIX}-card{str(card_id).lstrip('#')}"
    app = modal_mod.App(app_name)
    dep_image = modal_mod.Image.from_id(image_id).env({
        "PYTHONHASHSEED": "42",
        "CUBLAS_WORKSPACE_CONFIG": ":4096:8",
        "TORCH_FLOAT32_MATMUL_PRECISION": "high",
    })
    for local_dir, remote_path in build_modal_image_mounts(root):
        if not local_dir.is_dir():
            raise FileNotFoundError(f"missing_modal_mount_dir:{local_dir}")
        dep_image = dep_image.add_local_dir(str(local_dir), remote_path=remote_path)

    out_forward_dir = out / "modal_forward"
    out_receipts_dir = out / "modal_receipts"
    out_forward_dir.mkdir(parents=True, exist_ok=True)
    out_receipts_dir.mkdir(parents=True, exist_ok=True)

    spent_usd = 0.0
    per_model_receipts: dict[str, dict[str, Any]] = {}

    def _write_spend_ledger(in_flight_alias: str | None, in_flight_worst_usd: float) -> None:
        """Persist spend before and after every call, so a failed run still tells the next `--prior-spent-usd`."""
        (out / SPEND_LEDGER_FILENAME).write_text(
            json.dumps({
                "schema_version": "r33-colab-modal-spend-ledger-v1",
                "budget_card": str(card_id).lstrip("#"),
                "prior_spent_usd": prior_spent,
                "run_spent_usd": spent_usd,
                "in_flight_alias": in_flight_alias,
                "in_flight_worst_case_usd": in_flight_worst_usd,
                "next_prior_spent_usd": round(prior_spent + spent_usd + in_flight_worst_usd, 6),
            }, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )

    with ExitStack() as stack:
        fn_volumes: dict[str, Any] = {}
        if needs_volume:
            stage_dir = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="r33_modal_stage_")))
            payload_vol = stack.enter_context(modal_mod.Volume.ephemeral())
            mount_dir = str(getattr(payload_vol, "mount_path", EPHEMERAL_PAYLOAD_MOUNT))
            upload_pairs: list[tuple[Path, str]] = []
            for idx, (_, item) in enumerate(resolved_items):
                slug = f"{idx:02d}_{_safe_stage_slug(item['alias'])}"
                if item["fixture_via_volume"]:
                    gz_bytes = gzip.compress(item["_fixture_json_bytes"], compresslevel=1)
                    item["_fixture_json_bytes"] = None
                    fx_stage_file = stage_dir / f"{slug}.fixture.json.gz"
                    fx_stage_file.write_bytes(gz_bytes)
                    fx_rel = f"/fixtures/{slug}.fixture.json.gz"
                    upload_pairs.append((fx_stage_file, fx_rel))
                    item["fixture_volume_path"] = f"{mount_dir.rstrip('/')}/{fx_rel.lstrip('/')}"
                    item["fixture_sha256"] = hashlib.sha256(gz_bytes).hexdigest()
                if item["artifact_via_volume"]:
                    art_stage_file = stage_dir / f"{slug}_{item['artifact_filename']}"
                    art_stage_file.write_bytes(item["artifact_bytes"])
                    art_rel = f"/artifacts/{slug}_{item['artifact_filename']}"
                    upload_pairs.append((art_stage_file, art_rel))
                    item["artifact_volume_path"] = f"{mount_dir.rstrip('/')}/{art_rel.lstrip('/')}"
            with payload_vol.batch_upload(force=True) as batch:
                for local_p, remote_p in upload_pairs:
                    batch.put_file(local_p, remote_p)
            fn_volumes = {mount_dir: payload_vol}

        # Distinct functions & names from standalone `modal_container_worker` (zero `verify_publish` import!).
        vol_kwargs: dict[str, Any] = {"volumes": fn_volumes} if fn_volumes else {}
        remote_cpu_fn = app.function(
            name=CPU_FUNCTION_NAME,
            image=dep_image,
            cpu=2,
            memory=MODAL_CONTAINER_MEMORY_MIB,
            timeout=MODAL_CALL_TIMEOUT_S,
            **vol_kwargs,
        )(_load_serving_in_modal_cpu)
        remote_gpu_fn = app.function(
            name=GPU_FUNCTION_NAME,
            image=dep_image,
            gpu=resolved_gpu_type,
            cpu=2,
            memory=MODAL_CONTAINER_MEMORY_MIB,
            timeout=MODAL_CALL_TIMEOUT_S,
            **vol_kwargs,
        )(_load_serving_in_modal_gpu)

        with app.run():
            for spec, item in resolved_items:
                alias = item["alias"]
                next_worst = worst_case_call_cost_usd(requires_gpu=spec.requires_gpu, gpu_type=resolved_gpu_type)
                next_est = max(float(item["estimated_cost_usd"]), next_worst)
                if prior_spent + spent_usd + next_est > hard_cap_usd + 1e-9:
                    raise BudgetCapExceededError(
                        f"pre_call_budget_cap_exceeded:card={card_id}:alias={alias}:"
                        f"prior_spent={prior_spent}:spent={round(spent_usd, 6)}:next_est={next_est}:"
                        f"cumulative={round(prior_spent + spent_usd + next_est, 6)}:cap={hard_cap_usd}"
                    )

                rpc_payload: dict[str, Any] = {
                    "alias": alias,
                    "release_type": spec.release_type,
                    "base_family": spec.base_family,
                    "requires_rg_transform_checks": spec.requires_rg_transform_checks,
                    "artifact_path": item["artifact_path"],
                    "metadata_path": item["metadata_path"],
                    "artifact_filename": item["artifact_filename"],
                    "artifact_sha256": item["artifact_sha256"],
                    "metadata_bytes": item["metadata_bytes"],
                }
                if spec.requires_gpu:
                    rpc_payload["gpu_type"] = resolved_gpu_type
                if item["artifact_via_volume"]:
                    rpc_payload["artifact_volume_path"] = item["artifact_volume_path"]
                else:
                    rpc_payload["artifact_bytes"] = item["artifact_bytes"]
                if item["fixture_via_volume"]:
                    rpc_payload["fixture_volume_path"] = item["fixture_volume_path"]
                    rpc_payload["fixture_sha256"] = item["fixture_sha256"]
                else:
                    rpc_payload["fixture_payload"] = item["fixture_payload"]

                target_fn = remote_gpu_fn if spec.requires_gpu else remote_cpu_fn
                _write_spend_ledger(alias, next_worst)
                remote_res = target_fn.remote(rpc_payload)
                if not isinstance(remote_res, dict):
                    raise ValueError(f"modal_remote_result_not_object:{alias}")

                # Fail-closed: loaded_ok, elapsed_s, and forward_output are ALL mandatory.
                if remote_res.get("loaded_ok") is not True:
                    raise RuntimeError(f"modal_remote_load_not_ok:{alias}:loaded_ok={remote_res.get('loaded_ok')!r}")

                raw_elapsed = remote_res.get("elapsed_s")
                if raw_elapsed is None or isinstance(raw_elapsed, bool):
                    raise ValueError(f"modal_remote_elapsed_s_missing:{alias}")
                elapsed_s = float(raw_elapsed)
                if not math.isfinite(elapsed_s) or elapsed_s <= 0.0:
                    raise ValueError(f"modal_remote_elapsed_s_invalid:{alias}:{elapsed_s}")

                alias_expected_symbols: tuple[str, ...] = item["expected_symbols"]
                forward_payload = _validate_remote_forward_output(
                    remote_res.get("forward_output"),
                    alias=alias,
                    expected_rows=len(alias_expected_symbols),
                    expected_symbols=alias_expected_symbols,
                )

                # Compute actual cost from REAL elapsed time (NEVER fallback to estimated cost!).
                elapsed_cost = compute_modal_cost_usd(
                    elapsed_s=elapsed_s,
                    requires_gpu=spec.requires_gpu,
                    gpu_type=resolved_gpu_type,
                )
                metered_cost_raw = remote_res.get("billed_cost_usd")
                if metered_cost_raw is None:
                    metered_cost_raw = remote_res.get("cost_usd")
                if metered_cost_raw is not None:
                    if isinstance(metered_cost_raw, bool):
                        raise ValueError(f"invalid_metered_cost_usd:{alias}:{metered_cost_raw!r}")
                    metered_cost = float(metered_cost_raw)
                    if not math.isfinite(metered_cost) or metered_cost < 0.0:
                        raise ValueError(f"invalid_metered_cost_usd:{alias}:{metered_cost}")
                    actual_cost = round(max(elapsed_cost, metered_cost), 6)
                    cost_source = "metered_max_elapsed"
                else:
                    actual_cost = elapsed_cost
                    cost_source = "elapsed_rate_billing"

                spent_usd = round(spent_usd + actual_cost, 6)
                cumulative_spent_usd = round(prior_spent + spent_usd, 6)
                _write_spend_ledger(None, 0.0)
                if cumulative_spent_usd > hard_cap_usd + 1e-9:
                    raise BudgetCapExceededError(
                        f"post_call_budget_cap_exceeded:card={card_id}:alias={alias}:"
                        f"prior_spent={prior_spent}:spent={spent_usd}:cumulative={cumulative_spent_usd}:cap={hard_cap_usd}"
                    )

                (out_forward_dir / f"{alias}.json").write_text(
                    json.dumps(forward_payload, sort_keys=True, indent=2) + "\n",
                    encoding="utf-8",
                )

                receipt_entry = {
                    "alias": alias,
                    "v3_row": spec.v3_row,
                    "release_type": spec.release_type,
                    "image_id": image_id,
                    "live_sha": resolved_live_sha,
                    "gpu_type": resolved_gpu_type if spec.requires_gpu else None,
                    "compute_tier": str(remote_res.get("compute_tier") or ""),
                    "ephemeral_only": True,
                    "deployed": False,
                    "budget_card": str(card_id).lstrip("#"),
                    "cost_usd": actual_cost,
                    "elapsed_billing_cost_usd": elapsed_cost,
                    "cost_source": cost_source,
                    "run_cumulative_cost_usd": spent_usd,
                    "cumulative_cost_usd": cumulative_spent_usd,
                    "elapsed_s": elapsed_s,
                    "loaded_ok": True,
                    "loaded_via": str(remote_res.get("loaded_via") or ""),
                    "artifact_sha256": item["artifact_sha256"],
                    "weights_only_loaded": remote_res.get("weights_only_loaded"),
                    "expected_row_count": len(alias_expected_symbols),
                    "expected_symbols": list(alias_expected_symbols),
                    "expected_symbols_sha256": item["expected_symbols_sha256"],
                    "fixture_transport": "modal_volume" if item["fixture_via_volume"] else "inline_rpc",
                    "fixture_payload_bytes": item["fixture_payload_bytes"],
                    "artifact_transport": "modal_volume" if item["artifact_via_volume"] else "inline_rpc",
                    "invariants": dict(remote_res.get("invariants") or {}),
                }
                per_model_receipts[alias] = receipt_entry
                (out_receipts_dir / f"{alias}.json").write_text(
                    json.dumps(sanitize_report_payload(receipt_entry), sort_keys=True, indent=2) + "\n",
                    encoding="utf-8",
                )

    row_counts_by_alias = {
        alias: int(rec["expected_row_count"]) for alias, rec in per_model_receipts.items()
    }
    unique_row_counts = sorted(set(row_counts_by_alias.values()))
    consolidated = sanitize_report_payload({
        "schema_version": "r33-colab-modal-ephemeral-receipt-v1",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "live_sha": resolved_live_sha,
        "cohort_id": cohort_id or manifest_doc.get("cohort_id"),
        "run_key": run_key or manifest_doc.get("run_key"),
        "app_name": app_name,
        "ephemeral_only": True,
        "deployed": False,
        "image_id": image_id,
        "gpu_type": resolved_gpu_type,
        "budget_card": str(card_id).lstrip("#"),
        "budget_cap_usd": hard_cap_usd,
        "prior_spent_usd": prior_spent,
        "total_cost_usd": spent_usd,
        "cumulative_cost_usd": round(prior_spent + spent_usd, 6),
        "serving_fixture_row_count": unique_row_counts[0] if len(unique_row_counts) == 1 else None,
        "serving_fixture_row_counts": row_counts_by_alias,
        "models_loaded": list(per_model_receipts),
        "receipts": per_model_receipts,
    })
    (out / "modal_load_receipts.json").write_text(
        json.dumps(consolidated, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    return consolidated


def build_parser() -> argparse.ArgumentParser:
    epilog = (
        "Serving fixture requirements (CR r4 F6 / Card #649 F1+F3):\n"
        "  For any RG-checked model type (ModernNCA*, LightGBM_NOTECH*, LightGBM_CHIPFUND*, LightGBM_H20*),\n"
        "  `serving_fixture` (or `by_alias.<alias>`) MUST include `expected_universe_symbols` exported\n"
        "  independently by M1-c from the serving day's symbol universe; `min_universe_size` (if given)\n"
        "  MUST be >= len(set(expected_universe_symbols)). Missing list fails closed.\n"
        "  For ALSTM payload fixtures, `serving_fixture` (or `by_alias.ALSTM`) MUST include\n"
        "  `expected_sessions` from the sealed capture's full-market `price_session_dates(close.parquet)`\n"
        "  (with verified `official_calendar_sha256`); missing list fails closed."
    )
    parser = argparse.ArgumentParser(
        prog="modal_ephemeral_loader",
        description="Ephemeral Modal serving loader for G-C2 (#704, $1 cap) and D7 (#726, $3.30 cap). NEVER deploys.",
        epilog=epilog,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Input directory containing load_manifest.json")
    parser.add_argument("--output-dir", required=True, type=Path, help="Output directory for modal_forward/ & receipts")
    parser.add_argument("--card", required=True, choices=("704", "726"), help="Budget owner card (#704=$1, #726=$3.30)")
    parser.add_argument("--max-budget-usd", type=float, default=None, help="Optional tighter USD cap (<= card hard cap)")
    parser.add_argument(
        "--prior-spent-usd",
        type=float,
        default=0.0,
        help="Prior Modal USD spend already charged to this card before this run (cumulative <= card cap)",
    )
    parser.add_argument(
        "--gpu-type",
        default=DEFAULT_MODAL_GPU_TYPE,
        help=f"Modal GPU type for GPU models (default: {DEFAULT_MODAL_GPU_TYPE}; allowed: {', '.join(ALLOWED_MODAL_GPU_TYPES)})",
    )
    parser.add_argument(
        "--rpc-payload-max-bytes",
        type=int,
        default=DEFAULT_RPC_PAYLOAD_MAX_BYTES,
        help="Max inline RPC payload size in bytes before routing through ephemeral Modal Volume (default: 4 MiB)",
    )
    parser.add_argument("--image-id", default=None, help="Optional Modal image ID (must match lock_receipt.json)")
    parser.add_argument("--candidates", default=None, help="Optional comma-separated model alias list")
    parser.add_argument("--candidates-file", type=Path, default=None, help="Optional file containing model alias list")
    parser.add_argument("--live-sha", default=None, help="Optional live SHA provenance tag")
    parser.add_argument("--cohort-id", default=None, help="Optional cohort_id provenance tag")
    parser.add_argument("--run-key", default=None, help="Optional run_key provenance tag")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    try:
        candidates = parse_candidate_list(
            candidates_csv=args.candidates,
            candidates_file=args.candidates_file,
        )
        receipt = run_ephemeral_modal_load(
            input_dir=args.input_dir,
            output_dir=args.output_dir,
            card_id=args.card,
            candidates=candidates,
            max_budget_usd=args.max_budget_usd,
            prior_spent_usd=args.prior_spent_usd,
            gpu_type=args.gpu_type,
            rpc_payload_max_bytes=args.rpc_payload_max_bytes,
            explicit_image_id=args.image_id,
            live_sha=args.live_sha,
            cohort_id=args.cohort_id,
            run_key=args.run_key,
        )
        sys.stdout.write(json.dumps(receipt, sort_keys=True, indent=2) + "\n")
        return 0
    except Exception as exc:  # noqa: BLE001
        sys.stderr.write(json.dumps({"status": "error", "error": f"{type(exc).__name__}:{exc}"}) + "\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
