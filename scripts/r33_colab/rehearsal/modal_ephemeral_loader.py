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
    * Card `#726` (D7):       US$2.00 (`BUDGET_CAP_726_USD = 2.00`)
- Verifies `modal_app.py` `Image.from_id(...)` matches `scripts/r33_colab/env/lock/lock_receipt.json`.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import io
import json
import math
from pathlib import Path
import sys
import time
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

# Hard USD budget caps per Wei D7 / board#888 (NOT overridable upward).
BUDGET_CAP_704_USD: float = 1.00
BUDGET_CAP_726_USD: float = 2.00
CARD_BUDGET_CAPS_USD: Mapping[str, float] = {
    "704": BUDGET_CAP_704_USD,
    "726": BUDGET_CAP_726_USD,
}

# Conservative Modal hourly billing rates from SPEC V4 (used to compute actual cost from elapsed_s).
MODAL_L4_GPU_USD_PER_HOUR: float = 1.12
MODAL_CPU_USD_PER_HOUR: float = 0.29

# Pre-call conservative admission estimates (used ONLY for pre-flight cap gate, NEVER recorded as actual spend).
DEFAULT_GPU_LOAD_ESTIMATE_USD: float = 0.04
DEFAULT_CPU_LOAD_ESTIMATE_USD: float = 0.01

MIN_SERVING_FIXTURE_ROWS: int = 2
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
    """Enforce hard USD budget cap (`#704` = $1.00, `#726` = $2.00); overrides may only tighten."""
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


def compute_modal_cost_usd(*, elapsed_s: float, requires_gpu: bool) -> float:
    """Compute actual USD cost from real container elapsed seconds using SPEC V4 hourly rates."""
    secs = float(elapsed_s)
    if not math.isfinite(secs) or secs <= 0.0:
        raise ValueError(f"invalid_elapsed_s_for_billing:{elapsed_s!r}")
    hourly_rate = MODAL_L4_GPU_USD_PER_HOUR if requires_gpu else MODAL_CPU_USD_PER_HOUR
    return round(max(1e-6, (secs / 3600.0) * hourly_rate), 6)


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


def _resolve_fixture_scope(
    fixture_payload: Mapping[str, Any],
    *,
    alias: str,
) -> tuple[Mapping[str, Any], list[str], list[str]]:
    """Extract per-alias fixture scope and aligned `(dates, symbols)` (fail-closed)."""
    if not isinstance(fixture_payload, Mapping) or not fixture_payload:
        raise ValueError(f"serving_fixture_empty:{alias}")

    per_alias = fixture_payload.get("by_alias")
    scoped = (
        per_alias.get(alias)
        if isinstance(per_alias, Mapping) and isinstance(per_alias.get(alias), Mapping)
        else fixture_payload
    )

    symbols_raw = (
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
        or fixture_payload.get("symbols")
        or fixture_payload.get("keys")
    )
    if not isinstance(symbols_raw, list) or len(symbols_raw) < MIN_SERVING_FIXTURE_ROWS:
        raise ValueError(f"serving_fixture_symbols_invalid:{alias}")
    symbols = [str(s or "").strip() for s in symbols_raw]
    if any(not s for s in symbols):
        raise ValueError(f"serving_fixture_blank_symbol:{alias}")

    dates_raw = scoped.get("dates") or fixture_payload.get("dates")
    if isinstance(dates_raw, list):
        if len(dates_raw) != len(symbols):
            raise ValueError(f"serving_fixture_dates_length_mismatch:{alias}")
        dates = [str(d)[:10] for d in dates_raw]
    else:
        sw = scoped.get("serving_window") if isinstance(scoped.get("serving_window"), Mapping) else {}
        as_of = str(
            scoped.get("signal_date")
            or scoped.get("as_of")
            or sw.get("signal_date")
            or fixture_payload.get("signal_date")
            or fixture_payload.get("as_of")
            or ""
        ).strip()[:10]
        if not as_of:
            raise ValueError(f"serving_fixture_dates_or_as_of_missing:{alias}")
        dates = [as_of] * len(symbols)

    return scoped, dates, symbols


def _resolve_tabular_matrix(
    scoped: Mapping[str, Any],
    fixture_payload: Mapping[str, Any],
    *,
    alias: str,
    metadata: Mapping[str, Any],
    expected_rows: int,
    expected_feature_names: Sequence[str] | None = None,
) -> tuple[np.ndarray, list[str] | None]:
    """Extract and column-align a finite 2D float32 feature matrix for tabular models (fail-closed)."""
    raw_features = scoped.get("features")
    if raw_features is None:
        raw_features = fixture_payload.get("features")
    if raw_features is None:
        raise ValueError(f"serving_fixture_features_missing:{alias}")

    feature_names_fixture = scoped.get("feature_names") or fixture_payload.get("feature_names")
    x_arr = np.asarray(raw_features, dtype=np.float32)
    if x_arr.ndim != 2 or x_arr.shape[0] != expected_rows or x_arr.shape[1] < 1:
        raise ValueError(f"serving_fixture_features_shape_invalid:{alias}:{x_arr.shape}")

    target_feature_names = (
        list(expected_feature_names)
        if expected_feature_names is not None and len(expected_feature_names) > 0
        else (metadata.get("feature_names") if isinstance(metadata.get("feature_names"), list) else None)
    )
    resolved_names: list[str] | None = (
        [str(c) for c in feature_names_fixture]
        if isinstance(feature_names_fixture, list) and len(feature_names_fixture) == x_arr.shape[1]
        else None
    )
    if resolved_names is not None and target_feature_names:
        index_by_name = {name: idx for idx, name in enumerate(resolved_names)}
        missing_cols = [str(c) for c in target_feature_names if str(c) not in index_by_name]
        if missing_cols:
            raise ValueError(f"serving_fixture_missing_model_features:{alias}:{missing_cols[:5]}")
        col_idx = [index_by_name[str(c)] for c in target_feature_names]
        x_arr = x_arr[:, col_idx]
        resolved_names = [str(c) for c in target_feature_names]

    if not bool(np.all(np.isfinite(x_arr))):
        raise ValueError(f"serving_fixture_non_finite_features:{alias}")
    return x_arr, resolved_names


def _resolve_fixture_keys_and_matrix(
    fixture_payload: Mapping[str, Any],
    *,
    alias: str,
    metadata: Mapping[str, Any],
) -> tuple[list[str], list[str], np.ndarray]:
    """Extract aligned `(dates, symbols, X_matrix)` from the serving fixture (fail-closed)."""
    scoped, dates, symbols = _resolve_fixture_scope(fixture_payload, alias=alias)
    x_arr, _ = _resolve_tabular_matrix(
        scoped,
        fixture_payload,
        alias=alias,
        metadata=metadata,
        expected_rows=len(symbols),
    )
    return dates, symbols, x_arr


def _compute_rank_scores(raw_scores: np.ndarray) -> np.ndarray:
    """Compute average-tie percentile rank scores in [0, 1] matching serving contract."""
    from scipy.stats import rankdata

    n = len(raw_scores)
    if n < 2:
        raise ValueError(f"forward_row_count_lt_2:{n}")
    ranks = rankdata(raw_scores, method="average")
    return ((ranks - 1.0) / float(n - 1)).astype(np.float64)


def _extract_v3_invariants_from_loaded(
    *,
    alias: str,
    model_obj: Any,
    checkpoint_payload: Mapping[str, Any] | None,
    metadata: Mapping[str, Any],
    weights_only_loaded: bool | None,
    feature_count_loaded: int | None,
    fixture_payload: Mapping[str, Any],
    scoped_fixture: Mapping[str, Any] | None = None,
    history_sessions_loaded: int | None = None,
) -> dict[str, Any]:
    """Extract V3 table invariants directly from loaded model/checkpoint objects and metadata."""
    invariants: dict[str, Any] = {}
    if feature_count_loaded is not None:
        invariants["feature_count"] = int(feature_count_loaded)

    cp_meta = (
        checkpoint_payload.get("metadata")
        if isinstance(checkpoint_payload, Mapping) and isinstance(checkpoint_payload.get("metadata"), Mapping)
        else {}
    )

    # ModernNCA (#12): read retrieval bank rows and sha256 directly from loaded ModernNCA seeds[] or bank tensor.
    if isinstance(checkpoint_payload, Mapping):
        seeds_list = checkpoint_payload.get("seeds")
        if (
            isinstance(seeds_list, list)
            and seeds_list
            and isinstance(seeds_list[0], Mapping)
            and seeds_list[0].get("x_bank") is not None
        ):
            first_bank = seeds_list[0]["x_bank"]
            bank_rows = int(first_bank.shape[0]) if hasattr(first_bank, "shape") else len(first_bank)
            invariants["bank_rows"] = bank_rows
            # `modernnca_family.load_artifact_bytes` already verified `_compute_bank_sha256(seeds) == bank_sha256`.
            declared_bank_sha = str(
                checkpoint_payload.get("bank_sha256")
                or cp_meta.get("bank_sha256")
                or metadata.get("bank_sha256")
                or ""
            ).strip().lower().removeprefix("sha256:")
            if declared_bank_sha:
                invariants["bank_sha256"] = declared_bank_sha
        else:
            bank_obj = None
            for key in ("bank_x", "retrieval_bank", "bank", "context_x"):
                val = checkpoint_payload.get(key)
                if val is not None:
                    bank_obj = val
                    break
            if bank_obj is not None:
                if hasattr(bank_obj, "detach"):
                    bank_arr = np.ascontiguousarray(bank_obj.detach().cpu().numpy())
                else:
                    bank_arr = np.ascontiguousarray(np.asarray(bank_obj))
                if bank_arr.ndim >= 1:
                    invariants["bank_rows"] = int(bank_arr.shape[0])
                    computed_bank_sha = hashlib.sha256(bank_arr.tobytes()).hexdigest()
                    declared_bank_sha = str(
                        checkpoint_payload.get("bank_sha256") or metadata.get("bank_sha256") or ""
                    ).strip().lower().removeprefix("sha256:")
                    if declared_bank_sha and declared_bank_sha != computed_bank_sha:
                        raise RuntimeError(
                            f"modernnca_bank_sha256_mismatch:{alias}:declared={declared_bank_sha}:actual={computed_bank_sha}"
                        )
                    invariants["bank_sha256"] = computed_bank_sha

    if weights_only_loaded is not None:
        invariants["weights_only_loaded"] = bool(weights_only_loaded)

    # Schema / contract fields from loaded checkpoint or verified metadata.
    art_schema = (
        (checkpoint_payload.get("artifact_schema") if isinstance(checkpoint_payload, Mapping) else None)
        or (checkpoint_payload.get("schema_version") if isinstance(checkpoint_payload, Mapping) else None)
        or cp_meta.get("artifact_schema")
        or metadata.get("artifact_schema")
        or metadata.get("schema_version")
    )
    if art_schema:
        invariants["artifact_schema"] = str(art_schema)

    panel_contract = (
        (checkpoint_payload.get("panel_contract") if isinstance(checkpoint_payload, Mapping) else None)
        or (checkpoint_payload.get("input_contract_version") if isinstance(checkpoint_payload, Mapping) else None)
        or cp_meta.get("panel_contract")
        or cp_meta.get("input_contract_version")
        or metadata.get("panel_contract")
        or metadata.get("input_contract_version")
    )
    if panel_contract:
        invariants["panel_contract"] = str(panel_contract)

    hist_sessions = (
        history_sessions_loaded
        or (checkpoint_payload.get("history_sessions") if isinstance(checkpoint_payload, Mapping) else None)
        or cp_meta.get("history_sessions")
        or metadata.get("history_sessions")
        or (scoped_fixture.get("history_sessions") if isinstance(scoped_fixture, Mapping) else None)
        or fixture_payload.get("history_sessions")
    )
    if hist_sessions is not None:
        invariants["history_sessions"] = int(hist_sessions)

    # Variant / MASTER / RG / H20 / official_flow metadata checks.
    if isinstance(metadata.get("variant_metadata"), Mapping) and bool(metadata["variant_metadata"]):
        invariants["variant_metadata_verified"] = True
    elif (
        metadata.get("data_variant")
        or metadata.get("label_transform")
        or (isinstance(checkpoint_payload, Mapping) and checkpoint_payload.get("target"))
    ):
        invariants["variant_metadata_verified"] = True

    if (
        invariants.get("artifact_schema") == "torch_master_v1"
        and invariants.get("panel_contract") == "master-panel28-t20-v1"
    ):
        invariants["master_metadata_verified"] = True

    if (
        (isinstance(metadata.get("transform_receipt"), Mapping) and bool(metadata["transform_receipt"]))
        or (isinstance(checkpoint_payload, Mapping) and isinstance(checkpoint_payload.get("transform_config"), Mapping))
    ):
        invariants["transform_receipt_verified"] = True
    if (
        metadata.get("rg_universe_complete") is True
        or cp_meta.get("rg_universe_complete") is True
        or (isinstance(metadata.get("rg_universe"), Mapping) and metadata["rg_universe"].get("complete") is True)
    ):
        invariants["rg_universe_complete"] = True

    if metadata.get("label_horizon_days") is not None:
        invariants["label_horizon_days"] = int(metadata["label_horizon_days"])
    if metadata.get("label_known_dates_verified") is True or bool(metadata.get("label_known_dates")):
        invariants["label_known_dates_verified"] = True

    market_blocks = metadata.get("market_blocks") or metadata.get("feature_blocks") or []
    feat_names = metadata.get("feature_names") or []
    has_official_flow = (
        metadata.get("official_flow_block_present") is True
        or "official_flow" in (market_blocks if isinstance(market_blocks, list) else [])
        or any("official_flow" in str(f) or str(f).startswith("oflow_") for f in feat_names)
    )
    if has_official_flow:
        invariants["official_flow_block_present"] = True

    return invariants


def _infer_timexer_variant(
    *,
    metadata: Mapping[str, Any],
    artifact_bytes: bytes,
) -> str:
    """Resolve TimeXer variant (`price|exo137|price131|exo131`) from metadata or safe checkpoint."""
    tx_meta = metadata.get("timexer") if isinstance(metadata.get("timexer"), Mapping) else {}
    explicit = str(tx_meta.get("variant") or metadata.get("variant") or "").strip()
    if explicit in {"price", "exo137", "price131", "exo131"}:
        return explicit

    from app.formal_feature_contract import FEATURE131_SEMANTIC, timexer_semantic  # noqa: PLC0415
    from app.torch_safe_load import load_torch_checkpoint_safe  # noqa: PLC0415

    ckpt = load_torch_checkpoint_safe(io.BytesIO(artifact_bytes), map_location="cpu")
    if not isinstance(ckpt, Mapping):
        raise RuntimeError("timexer_checkpoint_not_dict")
    settings = ckpt.get("settings")
    exogenous = ckpt.get("exogenous")
    if not isinstance(settings, Mapping) or type(exogenous) is not bool:
        raise RuntimeError("timexer_checkpoint_missing_settings_or_exogenous")
    new_schema = timexer_semantic(dict(settings)) == FEATURE131_SEMANTIC
    if exogenous:
        return "exo131" if new_schema else "exo137"
    return "price131" if new_schema else "price"


def _run_torch_serving_forward(
    *,
    alias: str,
    base_family: str,
    artifact_bytes: bytes,
    actual_sha256: str,
    metadata: Mapping[str, Any],
    scoped: Mapping[str, Any],
    fixture_payload: Mapping[str, Any],
    dates: list[str],
    symbols: list[str],
    device: str,
) -> tuple[np.ndarray, int | None, str, dict[str, Any] | None, int | None]:
    """Load real `.pt` artifact via live SHA serving modules (`weights_only=True`) and run serving forward."""
    import torch  # noqa: PLC0415
    from app.torch_safe_load import load_torch_checkpoint_safe  # noqa: PLC0415

    # 1. ModernNCA: live `app.modernnca_family.load_artifact_bytes` + `predict_bundle` (seeds[] structure).
    if base_family == "ModernNCA":
        try:
            from app import modernnca_family  # type: ignore[import-not-found]  # noqa: PLC0415
        except ImportError as exc:
            raise RuntimeError(f"serving_module_not_merged:{alias}:app.modernnca_family") from exc
        bundle = modernnca_family.load_artifact_bytes(
            artifact_bytes,
            expected_checksum="sha256:" + actual_sha256,
        )
        bundle_feats = [str(c) for c in (bundle.get("feature_names") or ())]
        x_arr, feat_names = _resolve_tabular_matrix(
            scoped,
            fixture_payload,
            alias=alias,
            metadata=metadata,
            expected_rows=len(symbols),
            expected_feature_names=bundle_feats or None,
        )
        scores = np.asarray(
            modernnca_family.predict_bundle(
                bundle,
                x_arr,
                feature_names=feat_names,
                device=device,
            ),
            dtype=np.float64,
        ).reshape(-1)
        return (
            scores,
            len(bundle_feats) or int(x_arr.shape[1]),
            "app.modernnca_family.load_artifact_bytes+predict_bundle",
            bundle,
            None,
        )

    # 2. MASTER / MASTER_RESID3: live `app.master_family.load_artifact_bytes` + `predict_serving_universe` (seeds[]).
    if base_family == "MASTER":
        try:
            from app import master_family  # type: ignore[import-not-found]  # noqa: PLC0415
        except ImportError as exc:
            raise RuntimeError(f"serving_module_not_merged:{alias}:app.master_family") from exc
        bundle = master_family.load_artifact_bytes(
            artifact_bytes,
            expected_checksum="sha256:" + actual_sha256,
        )
        raw_sw = scoped.get("serving_window")
        if isinstance(raw_sw, Mapping):
            serving_window = dict(raw_sw)
            if "x_seq" not in serving_window:
                raise ValueError(f"master_serving_window_missing_x_seq:{alias}")
            serving_window["x_seq"] = np.asarray(serving_window["x_seq"], dtype=np.float32)
            serving_window.setdefault("signal_date", dates[0])
            serving_window.setdefault("symbols", list(symbols))
            if serving_window.get("base_mkt2") is not None:
                serving_window["base_mkt2"] = np.asarray(serving_window["base_mkt2"], dtype=np.float32)
        else:
            raw_x_seq = scoped.get("x_seq") if scoped.get("x_seq") is not None else fixture_payload.get("x_seq")
            if raw_x_seq is None:
                raise ValueError(f"master_serving_window_missing:{alias}")
            serving_window = {
                "signal_date": dates[0],
                "symbols": list(symbols),
                "x_seq": np.asarray(raw_x_seq, dtype=np.float32),
            }
            if scoped.get("base_mkt2") is not None:
                serving_window["base_mkt2"] = np.asarray(scoped["base_mkt2"], dtype=np.float32)

        raw_mkt16 = scoped.get("mkt16_vec")
        mkt16_vec = np.asarray(raw_mkt16, dtype=np.float32) if raw_mkt16 is not None else None
        results, _m_receipt = master_family.predict_serving_universe(
            bundle,
            serving_window,
            blocks=scoped.get("blocks"),
            conditioner=scoped.get("conditioner"),
            mkt16_vec=mkt16_vec,
            device=device,
        )
        by_sym = {str(r.get("symbol") or ""): r for r in results if isinstance(r, Mapping)}
        ordered_scores: list[float] = []
        for sym in symbols:
            row = by_sym.get(sym)
            if not row or row.get("available") is not True or row.get("raw_score") is None:
                err = row.get("error") if isinstance(row, Mapping) else "missing"
                raise RuntimeError(f"master_serving_prediction_failed:{alias}:{sym}:{err}")
            ordered_scores.append(float(row["raw_score"]))
        x_seq_arr = serving_window["x_seq"]
        hist_sessions = int(x_seq_arr.shape[1]) if x_seq_arr.ndim == 3 else None
        feat_cnt = int(x_seq_arr.shape[2]) if x_seq_arr.ndim == 3 else None
        return (
            np.asarray(ordered_scores, dtype=np.float64),
            feat_cnt,
            "app.master_family.load_artifact_bytes+predict_serving_universe",
            bundle,
            hist_sessions,
        )

    # 3. TimeXer: live `app.timexer_runtime.load_checkpoint` + `predict_inputs` (or `predict_asof`).
    if base_family == "TimeXer":
        from app.timexer_runtime import load_checkpoint, predict_asof, predict_inputs  # noqa: PLC0415

        expected_variant = _infer_timexer_variant(metadata=metadata, artifact_bytes=artifact_bytes)
        model, settings = load_checkpoint(
            artifact_bytes,
            expected_checksum="sha256:" + actual_sha256,
            expected_variant=expected_variant,
            device=device,
        )
        raw_inputs = scoped.get("timexer_inputs")
        if raw_inputs is None:
            raw_inputs = fixture_payload.get("timexer_inputs")
        if raw_inputs is not None:
            parsed_inputs: list[tuple[np.ndarray, float, float, float]] = []
            for item in raw_inputs:
                if isinstance(item, Mapping):
                    vals = np.asarray(item["values"], dtype=np.float32)
                    parsed_inputs.append((vals, float(item["mean"]), float(item["scale"]), float(item["last_price"])))
                else:
                    vals = np.asarray(item[0], dtype=np.float32)
                    parsed_inputs.append((vals, float(item[1]), float(item[2]), float(item[3])))
            if len(parsed_inputs) != len(symbols):
                raise ValueError(
                    f"timexer_inputs_row_count_mismatch:{alias}:inputs={len(parsed_inputs)}:symbols={len(symbols)}"
                )
            scores = np.asarray(predict_inputs(model, parsed_inputs, device=device), dtype=np.float64).reshape(-1)
            feat_cnt = int(parsed_inputs[0][0].shape[-1]) if parsed_inputs else None
            return (
                scores,
                feat_cnt,
                "app.timexer_runtime.load_checkpoint+predict_inputs",
                {"settings": settings, "variant": expected_variant},
                int(settings.get("seq_len")) if settings.get("seq_len") is not None else None,
            )

        raw_histories = scoped.get("histories")
        raw_feat_histories = scoped.get("feature_histories")
        raw_calendar = scoped.get("calendar")
        if isinstance(raw_histories, Mapping) and isinstance(raw_feat_histories, Mapping) and raw_calendar is not None:
            exogenous = expected_variant in {"exo137", "exo131"}
            histories = {str(k): (v[0], v[1]) for k, v in raw_histories.items()}
            feat_histories = {
                str(k): (v[0], np.asarray(v[1], dtype=np.float32)) for k, v in raw_feat_histories.items()
            }
            preds = predict_asof(
                model,
                settings=settings,
                exogenous=exogenous,
                histories=histories,
                feature_histories=feat_histories,
                calendar=list(raw_calendar),
                symbols=list(symbols),
                signal_date=dates[0],
                device=device,
            )
            by_sym = {str(r.get("symbol") or ""): r for r in preds}
            ordered_scores = []
            for sym in symbols:
                row = by_sym.get(sym)
                if not row or row.get("available") is not True or row.get("raw_score") is None:
                    raise RuntimeError(f"timexer_predict_asof_unavailable:{alias}:{sym}:{row.get('reason') if row else 'missing'}")
                ordered_scores.append(float(row["raw_score"]))
            return (
                np.asarray(ordered_scores, dtype=np.float64),
                None,
                "app.timexer_runtime.load_checkpoint+predict_asof",
                {"settings": settings, "variant": expected_variant},
                int(settings.get("seq_len")) if settings.get("seq_len") is not None else None,
            )
        raise ValueError(f"timexer_fixture_inputs_missing:{alias}")

    # Load standard single-state_dict torch checkpoint strictly via weights_only=True.
    payload = load_torch_checkpoint_safe(io.BytesIO(artifact_bytes), map_location="cpu")
    if not isinstance(payload, dict):
        raise RuntimeError(f"torch_checkpoint_not_dict:{alias}")

    state_dict = payload.get("state_dict")
    if not isinstance(state_dict, Mapping) or not state_dict:
        raise RuntimeError(f"torch_checkpoint_missing_state_dict:{alias}")

    architecture = payload.get("architecture")
    if not isinstance(architecture, Mapping):
        architecture = metadata.get("architecture") if isinstance(metadata.get("architecture"), Mapping) else {}
    embedded_meta = payload.get("metadata") if isinstance(payload.get("metadata"), Mapping) else {}
    effective_meta = {**dict(embedded_meta), **dict(metadata)}

    # 4. TabM / TabM_MKT* via live SHA `app.tabm_batch_runtime.predict_tabm_scores`
    if base_family == "TabM":
        from app.tabm_batch_runtime import TabMArtifact, _build_tabm_ranker, predict_tabm_scores  # noqa: PLC0415

        x_arr, _ = _resolve_tabular_matrix(
            scoped,
            fixture_payload,
            alias=alias,
            metadata=effective_meta,
            expected_rows=len(symbols),
        )
        model = _build_tabm_ranker(dict(architecture), effective_meta)
        model.load_state_dict(state_dict)
        model.eval()
        art = TabMArtifact(
            model=model,
            metadata=effective_meta,
            source_path=str(effective_meta.get("artifact_path") or alias),
            version=str(effective_meta.get("version") or "rehearsal"),
        )
        scores = np.asarray(predict_tabm_scores(art, features=x_arr), dtype=np.float64).reshape(-1)
        feat_count = int(architecture.get("n_features") or architecture.get("input_dim") or x_arr.shape[1])
        return scores, feat_count, "app.tabm_batch_runtime.predict_tabm_scores", payload, None

    # 5. GNN via live SHA `app.gnn_batch_runtime.predict_graphsage_scores` (applies feature_standardization & real graph!)
    if base_family == "GNN":
        from app.gnn_batch_runtime import (  # noqa: PLC0415
            GraphSAGEArtifact,
            _build_graphsage_ranker,
            predict_graphsage_scores,
        )

        x_arr, _ = _resolve_tabular_matrix(
            scoped,
            fixture_payload,
            alias=alias,
            metadata=effective_meta,
            expected_rows=len(symbols),
        )
        model = _build_graphsage_ranker(dict(architecture))
        model.load_state_dict(state_dict)
        model.eval()
        art = GraphSAGEArtifact(
            model=model,
            metadata=effective_meta,
            source_path=str(effective_meta.get("artifact_path") or alias),
            version=str(effective_meta.get("version") or "rehearsal"),
        )
        price_series = scoped.get("price_series") or fixture_payload.get("price_series") or []
        context_records = scoped.get("context_records")
        if context_records is None:
            context_records = fixture_payload.get("context_records")
        scores_arr, _graph_report = predict_graphsage_scores(
            art,
            node_features=x_arr,
            price_series=list(price_series),
            context_records=list(context_records) if context_records is not None else None,
        )
        scores = np.asarray(scores_arr, dtype=np.float64).reshape(-1)
        feat_count = int(architecture.get("n_features") or architecture.get("input_dim") or x_arr.shape[1])
        return scores, feat_count, "app.gnn_batch_runtime.predict_graphsage_scores", payload, None

    # 6. ALSTM via live SHA `app.alstm_family.predict_payloads` (applies checkpoint `input_normalization`!)
    if base_family == "ALSTM":
        from app import alstm_family as fam  # noqa: PLC0415

        raw_cfg = payload.get("config") if isinstance(payload.get("config"), Mapping) else architecture
        model_cfg = {k: raw_cfg[k] for k in ("d_feat", "hidden_size", "num_layers", "dropout") if k in raw_cfg}
        model = fam.build_model(model_cfg).to(device)
        model.load_state_dict(state_dict, strict=True)
        model.eval()

        norm = payload.get("input_normalization")
        if not isinstance(norm, Mapping):
            norm = effective_meta.get("input_normalization") if isinstance(effective_meta.get("input_normalization"), Mapping) else {}
        expected_width = fam.N_FIELDS * fam.SEQ_LEN
        if len(norm.get("median") or []) != expected_width or len(norm.get("scale") or []) != expected_width:
            raise RuntimeError(f"alstm_serving_normalization_missing:{alias}")

        alstm_payloads = (
            scoped.get("payloads")
            or scoped.get("alstm_payloads")
            or fixture_payload.get("alstm_payloads")
        )
        if isinstance(alstm_payloads, list) and alstm_payloads:
            results, _receipt = fam.predict_payloads(
                model,
                dict(norm),
                alstm_payloads,
                signal_date=dates[0],
                device=device,
            )
            by_sym = {str(r.get("symbol") or ""): r for r in results}
            ordered_scores = []
            for sym in symbols:
                row = by_sym.get(sym)
                if not row or row.get("available") is not True or row.get("raw_score") is None:
                    err = row.get("error") if isinstance(row, Mapping) else "missing"
                    raise RuntimeError(f"alstm_predict_payloads_failed:{alias}:{sym}:{err}")
                ordered_scores.append(float(row["raw_score"]))
            return (
                np.asarray(ordered_scores, dtype=np.float64),
                expected_width,
                "app.alstm_family.predict_payloads",
                payload,
                fam.SEQ_LEN,
            )

        # Fallback only if caller supplied pre-built raw Alpha360 360-dim windows: still apply exact Windows normalization!
        x_arr, _ = _resolve_tabular_matrix(
            scoped,
            fixture_payload,
            alias=alias,
            metadata=effective_meta,
            expected_rows=len(symbols),
        )
        if x_arr.shape[1] != expected_width:
            raise ValueError(f"alstm_window_width_invalid:{alias}:actual={x_arr.shape[1]}:expected={expected_width}")
        med_t = torch.from_numpy(np.asarray(norm["median"], dtype=np.float64)).float().to(device)
        scale_t = torch.from_numpy(np.asarray(norm["scale"], dtype=np.float64)).float().to(device)
        x_t = (torch.from_numpy(x_arr).to(device) - med_t) / scale_t
        x_t = torch.nan_to_num(torch.clamp(x_t, -fam.NORM_CLIP, fam.NORM_CLIP), nan=0.0)
        with torch.inference_mode():
            out = model(x_t)
        scores = out.detach().cpu().numpy().astype(np.float64).reshape(-1)
        return scores, expected_width, "app.alstm_family.build_model+input_normalization", payload, fam.SEQ_LEN

    raise RuntimeError(f"unsupported_torch_serving_loader:{alias}:base_family={base_family}")


def _run_nf_serving_forward(
    *,
    alias: str,
    base_family: str,
    artifact_bytes: bytes,
    metadata: Mapping[str, Any],
    scoped: Mapping[str, Any],
    fixture_payload: Mapping[str, Any],
    dates: list[str],
    symbols: list[str],
) -> tuple[np.ndarray, Any, str]:
    """Load real NeuralForecast `.zip` artifact and run live `_predict_horizon_by_id_with_column`."""
    import pandas as pd  # noqa: PLC0415
    from app.neuralforecast_sequence_runtime import (  # noqa: PLC0415
        DEFAULT_PRED_LEN,
        DEFAULT_SEQ_LEN,
        SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1,
        _predict_horizon_by_id_with_column,
        _series_list_to_calendar_df_rows,
        _series_list_to_df_rows,
        resolve_sequence_window_semantic,
    )
    from app.nf_artifact_safe import load_nf_artifact_safe  # noqa: PLC0415

    model_obj = load_nf_artifact_safe(artifact_bytes)
    if model_obj is None:
        raise RuntimeError(f"nf_artifact_load_failed:{alias}")

    raw_nf = scoped.get("nf_dataframe")
    if raw_nf is None:
        raw_nf = fixture_payload.get("nf_dataframe")
    raw_series = scoped.get("series_list")
    if raw_series is None:
        raw_series = fixture_payload.get("series_list")

    if raw_nf is not None:
        df = raw_nf.copy() if isinstance(raw_nf, pd.DataFrame) else pd.DataFrame(raw_nf)
    elif isinstance(raw_series, list) and raw_series:
        window_semantic = resolve_sequence_window_semantic(dict(metadata))
        seq_len = int(metadata.get("seq_len") or DEFAULT_SEQ_LEN)
        if window_semantic == SEQUENCE_WINDOW_SEMANTIC_CALENDAR_FFILL_V1:
            rows, eval_rows = _series_list_to_calendar_df_rows(
                raw_series,
                seq_len=seq_len,
                signal_date=dates[0],
            )
        else:
            rows, eval_rows = _series_list_to_df_rows(raw_series, seq_len=seq_len)
        row_errs = [r for r in eval_rows if r.get("error")]
        if row_errs:
            raise ValueError(f"nf_series_list_invalid:{alias}:{row_errs[0]}")
        df = pd.DataFrame(rows)
    else:
        raise ValueError(f"nf_serving_fixture_dataframe_missing:{alias}")

    required_cols = {"unique_id", "ds", "y"}
    if not required_cols.issubset(set(df.columns)):
        raise ValueError(f"nf_dataframe_missing_columns:{alias}:{sorted(required_cols - set(df.columns))}")
    df = df.copy()
    df["unique_id"] = df["unique_id"].astype(str)
    if not pd.api.types.is_integer_dtype(df["ds"]) and not pd.api.types.is_datetime64_any_dtype(df["ds"]):
        df["ds"] = pd.to_datetime(df["ds"])

    pred_len = int(metadata.get("pred_len") or getattr(model_obj, "h", None) or DEFAULT_PRED_LEN)
    horizon_idx = int(scoped.get("horizon_idx") or scoped.get("horizon_used") or pred_len)
    pred_by_id, _pred_col = _predict_horizon_by_id_with_column(
        model_obj,
        df,
        horizon_idx=horizon_idx,
        model_name=base_family,
    )
    missing_uids = [s for s in symbols if s not in pred_by_id]
    if missing_uids:
        raise RuntimeError(f"nf_predictions_missing_symbols:{alias}:{missing_uids[:5]}")
    raw_scores = np.asarray([float(pred_by_id[s]) for s in symbols], dtype=np.float64)
    return raw_scores, model_obj, "app.neuralforecast_sequence_runtime._predict_horizon_by_id_with_column"


def _load_serving_in_modal_container(
    request_item: dict[str, Any],
    *,
    compute_tier: str = "cpu_2",
) -> dict[str, Any]:
    """Container-side serving loader executed inside Modal ephemeral app (`with app.run():`).

    Uses live SHA `ml-service/app` serving loader code mounted into `/root/app` (or local repo
    during offline unit tests). Actually loads the artifact bytes, runs a forward pass on the
    fixed serving fixture, validates finite outputs, and extracts V3 invariants from the loaded
    object. Fails closed on missing/corrupt artifacts, checksum mismatches, or NaN outputs.
    """
    started = time.monotonic()

    # Ensure ml-service/app is importable whether running inside Modal (/root) or local unit test.
    for candidate_dir in ("/root", str(default_repo_root() / "ml-service")):
        if Path(candidate_dir).is_dir() and candidate_dir not in sys.path:
            sys.path.insert(0, candidate_dir)

    alias = str(request_item.get("alias") or "").strip()
    if not alias:
        raise ValueError("modal_container_missing_alias")
    base_family = str(request_item.get("base_family") or "").strip()
    if not base_family:
        base_family = resolve_model_type_spec(alias).base_family

    # Obtain real artifact bytes & metadata bytes (prefer bytes shipped into container; fail-closed if missing).
    artifact_bytes = request_item.get("artifact_bytes")
    artifact_filename = str(request_item.get("artifact_filename") or "").strip()
    artifact_path_str = str(request_item.get("artifact_path") or "").strip()
    if artifact_bytes is None:
        if not artifact_path_str:
            raise FileNotFoundError(f"missing_artifact_bytes_and_path:{alias}")
        art_p = Path(artifact_path_str)
        if not art_p.is_file():
            raise FileNotFoundError(f"missing_artifact_file:{alias}:{artifact_path_str}")
        artifact_bytes = art_p.read_bytes()
        if not artifact_filename:
            artifact_filename = art_p.name
    elif isinstance(artifact_bytes, (bytearray, memoryview)):
        artifact_bytes = bytes(artifact_bytes)
    elif not isinstance(artifact_bytes, bytes):
        raise ValueError(f"invalid_artifact_bytes_type:{alias}")

    if not artifact_bytes:
        raise ValueError(f"empty_artifact_bytes:{alias}")
    if not artifact_filename:
        artifact_filename = Path(artifact_path_str).name if artifact_path_str else f"{alias}.bin"

    metadata_bytes = request_item.get("metadata_bytes")
    metadata_path_str = str(request_item.get("metadata_path") or "").strip()
    if metadata_bytes is None:
        if not metadata_path_str:
            raise FileNotFoundError(f"missing_metadata_bytes_and_path:{alias}")
        meta_p = Path(metadata_path_str)
        if not meta_p.is_file():
            raise FileNotFoundError(f"missing_metadata_file:{alias}:{metadata_path_str}")
        metadata_bytes = meta_p.read_bytes()
    elif isinstance(metadata_bytes, (bytearray, memoryview)):
        metadata_bytes = bytes(metadata_bytes)
    elif not isinstance(metadata_bytes, bytes):
        raise ValueError(f"invalid_metadata_bytes_type:{alias}")

    metadata = json.loads(metadata_bytes.decode("utf-8").lstrip("\ufeff"))
    if not isinstance(metadata, dict):
        raise ValueError(f"metadata_not_json_object:{alias}")

    # Verify artifact byte integrity against expected_sha256 and metadata checksum if declared.
    actual_sha256 = hashlib.sha256(artifact_bytes).hexdigest()
    expected_sha = str(request_item.get("artifact_sha256") or "").strip().lower().removeprefix("sha256:")
    if expected_sha and actual_sha256 != expected_sha:
        raise RuntimeError(f"artifact_sha256_mismatch_in_container:{alias}")
    meta_checksum = str(
        metadata.get("checksum") or metadata.get("artifact_checksum") or ""
    ).strip().lower().removeprefix("sha256:")
    if meta_checksum and len(meta_checksum) == 64 and actual_sha256 != meta_checksum:
        raise RuntimeError(f"artifact_metadata_checksum_mismatch:{alias}")

    # Import live SHA serving resolver and validate contract presence.
    from app import serving_resolver  # noqa: PLC0415

    if not hasattr(serving_resolver, "ARTIFACT_EXTENSIONS"):
        raise RuntimeError("serving_resolver_missing_artifact_extensions")

    fixture_payload = request_item.get("fixture_payload")
    if not isinstance(fixture_payload, Mapping):
        raise ValueError(f"serving_fixture_missing:{alias}")
    scoped, dates, symbols = _resolve_fixture_scope(fixture_payload, alias=alias)

    lower_name = artifact_filename.lower()
    checkpoint_payload: dict[str, Any] | None = None
    weights_only_loaded: bool | None = None
    feature_count_loaded: int | None = None
    history_sessions_loaded: int | None = None
    model_obj: Any = None
    loaded_via = ""

    if lower_name.endswith((".txt", ".npz", ".joblib")):
        from app.artifact_runtime_versions import load_tree_artifact_with_health  # noqa: PLC0415

        x_arr, _ = _resolve_tabular_matrix(
            scoped,
            fixture_payload,
            alias=alias,
            metadata=metadata,
            expected_rows=len(symbols),
        )
        model_obj, health = load_tree_artifact_with_health(
            io.BytesIO(artifact_bytes),
            artifact_name=artifact_filename,
        )
        if model_obj is None or health.get("status") != "ok":
            raise RuntimeError(f"tree_artifact_load_failed:{alias}:{health.get('error') or health.get('status')}")
        if hasattr(model_obj, "num_feature"):
            feature_count_loaded = int(model_obj.num_feature())
        elif hasattr(model_obj, "n_features_in_"):
            feature_count_loaded = int(model_obj.n_features_in_)
        if feature_count_loaded is not None and x_arr.shape[1] != feature_count_loaded:
            raise ValueError(
                f"serving_fixture_feature_width_mismatch:{alias}:fixture={x_arr.shape[1]}:model={feature_count_loaded}"
            )
        raw_scores = np.asarray(model_obj.predict(x_arr), dtype=np.float64).reshape(-1)
        loaded_via = f"app.artifact_runtime_versions.load_tree_artifact_with_health:{health.get('format', 'tree')}"

    elif lower_name.endswith((".pt", ".pth")):
        import torch  # noqa: PLC0415

        device = "cuda" if (compute_tier == "gpu_l4" and torch.cuda.is_available()) else "cpu"
        (
            raw_scores,
            feature_count_loaded,
            loaded_via,
            checkpoint_payload,
            history_sessions_loaded,
        ) = _run_torch_serving_forward(
            alias=alias,
            base_family=base_family,
            artifact_bytes=artifact_bytes,
            actual_sha256=actual_sha256,
            metadata=metadata,
            scoped=scoped,
            fixture_payload=fixture_payload,
            dates=dates,
            symbols=symbols,
            device=device,
        )
        weights_only_loaded = True

    elif lower_name.endswith(".zip"):
        raw_scores, model_obj, loaded_via = _run_nf_serving_forward(
            alias=alias,
            base_family=base_family,
            artifact_bytes=artifact_bytes,
            metadata=metadata,
            scoped=scoped,
            fixture_payload=fixture_payload,
            dates=dates,
            symbols=symbols,
        )

    else:
        raise ValueError(f"unsupported_artifact_extension:{alias}:{artifact_filename}")

    if len(raw_scores) != len(symbols):
        raise RuntimeError(
            f"forward_output_row_count_mismatch:{alias}:actual={len(raw_scores)}:expected={len(symbols)}"
        )
    if not bool(np.all(np.isfinite(raw_scores))):
        raise RuntimeError(f"forward_output_non_finite:{alias}")

    rank_scores = _compute_rank_scores(raw_scores)
    invariants = _extract_v3_invariants_from_loaded(
        alias=alias,
        model_obj=model_obj,
        checkpoint_payload=checkpoint_payload,
        metadata=metadata,
        weights_only_loaded=weights_only_loaded,
        feature_count_loaded=feature_count_loaded,
        fixture_payload=fixture_payload,
        scoped_fixture=scoped,
        history_sessions_loaded=history_sessions_loaded,
    )

    elapsed_s = round(max(1e-6, time.monotonic() - started), 6)
    return {
        "alias": alias,
        "loaded_ok": True,
        "elapsed_s": elapsed_s,
        "compute_tier": compute_tier,
        "artifact_sha256": actual_sha256,
        "weights_only_loaded": weights_only_loaded,
        "loaded_via": loaded_via,
        "forward_output": {
            "dates": dates,
            "symbols": symbols,
            "raw_scores": [float(v) for v in raw_scores],
            "rank_scores": [float(v) for v in rank_scores],
        },
        "invariants": invariants,
    }


def _load_serving_in_modal_cpu(request_item: dict[str, Any]) -> dict[str, Any]:
    """Distinct Modal CPU function entrypoint (prevents function name collision with GPU entrypoint)."""
    return _load_serving_in_modal_container(request_item, compute_tier="cpu_2")


def _load_serving_in_modal_gpu(request_item: dict[str, Any]) -> dict[str, Any]:
    """Distinct Modal L4 GPU function entrypoint (prevents function name collision with CPU entrypoint)."""
    return _load_serving_in_modal_container(request_item, compute_tier="gpu_l4")


def _validate_remote_forward_output(
    forward_payload: Any,
    *,
    alias: str,
    expected_rows: int,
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
    if "dates" in forward_payload and "symbols" in forward_payload:
        if len(forward_payload["dates"]) != expected_rows or len(forward_payload["symbols"]) != expected_rows:
            raise ValueError(f"modal_forward_output_key_length_mismatch:{alias}")
    elif "keys" in forward_payload:
        if len(forward_payload["keys"]) != expected_rows:
            raise ValueError(f"modal_forward_output_key_length_mismatch:{alias}")
    else:
        raise ValueError(f"modal_forward_output_keys_missing:{alias}")
    return forward_payload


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
      "estimated_cost_usd": 0.03 } }, "serving_fixture": { "dates": [...], "symbols": [...], "features": [[...]] } }`
    """
    hard_cap_usd = resolve_hard_budget_cap(card_id, max_budget_usd=max_budget_usd)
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

    fixture_symbols = serving_fixture.get("symbols") or serving_fixture.get("keys")
    if not isinstance(fixture_symbols, list) or len(fixture_symbols) < MIN_SERVING_FIXTURE_ROWS:
        raise ValueError(
            f"serving_fixture_too_small:rows={len(fixture_symbols) if isinstance(fixture_symbols, list) else 0}:min={MIN_SERVING_FIXTURE_ROWS}"
        )
    expected_fixture_rows = len(fixture_symbols)

    target_aliases = tuple(candidates) if candidates is not None else V3_REQUIRED_ALIASES
    if not target_aliases:
        raise ValueError("candidate_list_empty")

    # Fail-closed validation of ALL aliases, artifact files, and metadata files BEFORE touching Modal or spending $0.01.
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

        est_cost = float(
            entry.get("estimated_cost_usd")
            if entry.get("estimated_cost_usd") is not None
            else (DEFAULT_GPU_LOAD_ESTIMATE_USD if spec.requires_gpu else DEFAULT_CPU_LOAD_ESTIMATE_USD)
        )
        if not math.isfinite(est_cost) or est_cost < 0.0:
            raise ValueError(f"invalid_estimated_cost_usd:{alias}:{est_cost}")

        resolved_items.append((
            spec,
            {
                **entry,
                "alias": alias,
                "artifact_filename": art_file.name,
                "artifact_bytes": art_bytes,
                "artifact_sha256": hashlib.sha256(art_bytes).hexdigest(),
                "metadata_bytes": meta_bytes,
                "estimated_cost_usd": est_cost,
            },
        ))

    image_id = resolve_verified_image_id(repo_root=repo_root, explicit_image_id=explicit_image_id)

    # Pre-flight total estimate check (fail-closed before even creating an ephemeral Modal app).
    total_estimated = round(sum(item["estimated_cost_usd"] for _, item in resolved_items), 6)
    if total_estimated > hard_cap_usd + 1e-9:
        raise BudgetCapExceededError(
            f"estimated_cost_exceeds_hard_cap:card={card_id}:estimated={total_estimated}:cap={hard_cap_usd}"
        )

    if modal_module is None:
        import modal as _real_modal  # noqa: PLC0415

        modal_mod = _real_modal
    else:
        modal_mod = modal_module

    root = Path(repo_root).resolve() if repo_root is not None else default_repo_root()
    app_name = f"{EPHEMERAL_APP_NAME_PREFIX}-card{str(card_id).lstrip('#')}"
    app = modal_mod.App(app_name)
    dep_image = (
        modal_mod.Image.from_id(image_id)
        .env({
            "PYTHONHASHSEED": "42",
            "CUBLAS_WORKSPACE_CONFIG": ":4096:8",
            "TORCH_FLOAT32_MATMUL_PRECISION": "high",
        })
        .add_local_dir(str(root / "ml-controller" / "services"), remote_path="/root/services")
        .add_local_dir(str(root / "ml-service" / "app"), remote_path="/root/app")
    )

    # Distinct functions & names for CPU vs GPU (eliminates Modal function name collision!).
    remote_cpu_fn = app.function(name=CPU_FUNCTION_NAME, image=dep_image, cpu=2, timeout=300)(
        _load_serving_in_modal_cpu
    )
    remote_gpu_fn = app.function(name=GPU_FUNCTION_NAME, image=dep_image, gpu="L4", cpu=2, timeout=300)(
        _load_serving_in_modal_gpu
    )

    out_forward_dir = out / "modal_forward"
    out_receipts_dir = out / "modal_receipts"
    out_forward_dir.mkdir(parents=True, exist_ok=True)
    out_receipts_dir.mkdir(parents=True, exist_ok=True)

    spent_usd = 0.0
    per_model_receipts: dict[str, dict[str, Any]] = {}

    with app.run():
        for spec, item in resolved_items:
            alias = item["alias"]
            next_est = float(item["estimated_cost_usd"])
            if spent_usd + next_est > hard_cap_usd + 1e-9:
                raise BudgetCapExceededError(
                    f"pre_call_budget_cap_exceeded:card={card_id}:alias={alias}:"
                    f"spent={round(spent_usd, 6)}:next_est={next_est}:cap={hard_cap_usd}"
                )

            target_fn = remote_gpu_fn if spec.requires_gpu else remote_cpu_fn
            remote_res = target_fn.remote({
                "alias": alias,
                "release_type": spec.release_type,
                "base_family": spec.base_family,
                "artifact_path": item["artifact_path"],
                "metadata_path": item["metadata_path"],
                "artifact_filename": item["artifact_filename"],
                "artifact_bytes": item["artifact_bytes"],
                "artifact_sha256": item["artifact_sha256"],
                "metadata_bytes": item["metadata_bytes"],
                "fixture_payload": serving_fixture,
            })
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

            scoped_fx = (
                serving_fixture.get("by_alias", {}).get(alias)
                if isinstance(serving_fixture.get("by_alias"), Mapping)
                else None
            )
            alias_syms = (
                (scoped_fx.get("symbols") or scoped_fx.get("keys"))
                if isinstance(scoped_fx, Mapping)
                else None
            )
            alias_expected_rows = (
                len(alias_syms) if isinstance(alias_syms, list) and alias_syms else expected_fixture_rows
            )
            forward_payload = _validate_remote_forward_output(
                remote_res.get("forward_output"),
                alias=alias,
                expected_rows=alias_expected_rows,
            )

            # Compute actual cost from REAL elapsed time (NEVER fallback to estimated cost!).
            elapsed_cost = compute_modal_cost_usd(elapsed_s=elapsed_s, requires_gpu=spec.requires_gpu)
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
            if spent_usd > hard_cap_usd + 1e-9:
                raise BudgetCapExceededError(
                    f"post_call_budget_cap_exceeded:card={card_id}:alias={alias}:"
                    f"spent={spent_usd}:cap={hard_cap_usd}"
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
                "ephemeral_only": True,
                "deployed": False,
                "budget_card": str(card_id).lstrip("#"),
                "cost_usd": actual_cost,
                "elapsed_billing_cost_usd": elapsed_cost,
                "cost_source": cost_source,
                "cumulative_cost_usd": spent_usd,
                "elapsed_s": elapsed_s,
                "loaded_ok": True,
                "loaded_via": str(remote_res.get("loaded_via") or ""),
                "artifact_sha256": item["artifact_sha256"],
                "weights_only_loaded": remote_res.get("weights_only_loaded"),
                "invariants": dict(remote_res.get("invariants") or {}),
            }
            per_model_receipts[alias] = receipt_entry
            (out_receipts_dir / f"{alias}.json").write_text(
                json.dumps(sanitize_report_payload(receipt_entry), sort_keys=True, indent=2) + "\n",
                encoding="utf-8",
            )

    consolidated = sanitize_report_payload({
        "schema_version": "r33-colab-modal-ephemeral-receipt-v1",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "live_sha": live_sha or manifest_doc.get("live_sha"),
        "cohort_id": cohort_id or manifest_doc.get("cohort_id"),
        "run_key": run_key or manifest_doc.get("run_key"),
        "app_name": app_name,
        "ephemeral_only": True,
        "deployed": False,
        "image_id": image_id,
        "budget_card": str(card_id).lstrip("#"),
        "budget_cap_usd": hard_cap_usd,
        "total_cost_usd": spent_usd,
        "serving_fixture_row_count": expected_fixture_rows,
        "models_loaded": list(per_model_receipts),
        "receipts": per_model_receipts,
    })
    (out / "modal_load_receipts.json").write_text(
        json.dumps(consolidated, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    return consolidated


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="modal_ephemeral_loader",
        description="Ephemeral Modal serving loader for G-C2 (#704, $1 cap) and D7 (#726, $2 cap). NEVER deploys.",
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Input directory containing load_manifest.json")
    parser.add_argument("--output-dir", required=True, type=Path, help="Output directory for modal_forward/ & receipts")
    parser.add_argument("--card", required=True, choices=("704", "726"), help="Budget owner card (#704=$1, #726=$2)")
    parser.add_argument("--max-budget-usd", type=float, default=None, help="Optional tighter USD cap (<= card hard cap)")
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
