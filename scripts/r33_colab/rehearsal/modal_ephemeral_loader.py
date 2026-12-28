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
import json
import math
from pathlib import Path
import sys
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
    dep_image = modal_mod.Image.from_id(image_id).env({
        "PYTHONHASHSEED": "42",
        "CUBLAS_WORKSPACE_CONFIG": ":4096:8",
        "TORCH_FLOAT32_MATMUL_PRECISION": "high",
    })
    for local_dir, remote_path in build_modal_image_mounts(root):
        if not local_dir.is_dir():
            raise FileNotFoundError(f"missing_modal_mount_dir:{local_dir}")
        dep_image = dep_image.add_local_dir(str(local_dir), remote_path=remote_path)

    # Distinct functions & names from standalone `modal_container_worker` (zero `verify_publish` import!).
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
                "requires_rg_transform_checks": spec.requires_rg_transform_checks,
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
        description="Ephemeral Modal serving loader for G-C2 (#704, $1 cap) and D7 (#726, $2 cap). NEVER deploys.",
        epilog=epilog,
        formatter_class=argparse.RawDescriptionHelpFormatter,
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
