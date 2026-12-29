"""Standalone Modal container serving worker for G-C2 (#704) and D7 (#726).

Design invariants (CR r3 F1 & F2):
- ZERO top-level imports from `verify_publish`, `rehearsal.common`, `runner`, or `ml-controller`.
  Inside a real Modal container (`/root/app`, `/root/services`, `/root/data/feature_registry`,
  plus auto-mounted `/root/scripts`), importing this module NEVER touches `ml-controller/` or
  `verify_publish/artifact_gate.py`.
- Loads artifacts via live SHA serving modules (`load_tree_artifact_with_health`,
  `load_torch_checkpoint_safe(weights_only=True)`, `modernnca_family.predict_serving_universe`,
  `master_family.predict_serving_universe`, `variant_challengers.serving_transform_batch`,
  `tabm_batch_runtime.predict_tabm_scores`, `gnn_batch_runtime.predict_graphsage_scores`,
  `alstm_family.predict_payloads`, `timexer_runtime`, `neuralforecast_sequence_runtime`).
- Extracts V3 invariants STRICTLY from real artifact/metadata contracts and live serving calls:
    * Transform receipt: `metadata.variant_challenger.receipt` (`transform` + `step_receipts`),
      matching controller `active8_release_model_profiles._variant_metadata_blocker`.
    * H20: `label_horizon:20` step receipt's `horizon == 20` and valid `label_known_date_max`.
    * Official flow: `metadata.market_conditioner.arm` in `{"mkt16o", "mkt18o"}` with valid
      `artifact_conditioner_metadata` receipt and BOTH `foreign_net_5d_market_official` and
      `foreign_consecutive_sell_official` present in `feature_names`.
    * RG universe completeness: proven at serving time by calling live
      `modernnca_family.predict_serving_universe` or `variant_challengers.serving_transform_batch`
      with `expected_universe_symbols` (NOT read from any fabricated metadata flag).
"""
from __future__ import annotations

from datetime import date
import gzip
import hashlib
import io
import json
from pathlib import Path
import sys
import time
from typing import Any, Mapping, Sequence

import numpy as np

MIN_SERVING_FIXTURE_ROWS: int = 2

_VARIANT_ARTIFACT_SCHEMA = "variant-challenger-artifact-v1"
_MARKET_CONDITIONER_ARTIFACT_SCHEMA = "market-conditioner-artifact-v1"
_OFFICIAL_FLOW_ARMS = frozenset({"mkt16o", "mkt18o"})
_OFFICIAL_FLOW_REQUIRED_FEATURES: tuple[str, str] = (
    "foreign_net_5d_market_official",
    "foreign_consecutive_sell_official",
)
_RG_VARIANT_ALIASES = frozenset({
    "LightGBM_NOTECH",
    "LightGBM_NOTECHM_RG",
    "LightGBM_CHIPFUND",
    "LightGBM_CHIPFUNDM_RG",
    "LightGBM_H20",
    "LightGBM_H20M_RG",
    "LightGBM_NOTECH_MKT16O",
    "LightGBM_CHIPFUND_MKT16O",
    "LightGBM_H20_MKT16O",
})
_ALIAS_TO_BASE_FAMILY: Mapping[str, str] = {
    "LightGBM": "LightGBM",
    "ExtraTrees": "ExtraTrees",
    "TabM": "TabM",
    "GNN": "GNN",
    "TimeXer": "TimeXer",
    "PatchTST": "PatchTST",
    "iTransformer": "iTransformer",
    "ALSTM": "ALSTM",
    "ExtraTrees_MKT16": "ExtraTrees",
    "TabM_MKT9": "TabM",
    "LightGBM_NOETF": "LightGBM",
    "ModernNCA": "ModernNCA",
    "ModernNCA_CHIPFUNDM": "ModernNCA",
    "MASTER": "MASTER",
    "MASTER_MKT16_5D": "MASTER",
    "MASTER_RESID3": "MASTER",
    "MASTER_MKT16_RESID3": "MASTER",
    "LightGBM_NOTECH": "LightGBM",
    "LightGBM_NOTECHM_RG": "LightGBM",
    "LightGBM_CHIPFUND": "LightGBM",
    "LightGBM_CHIPFUNDM_RG": "LightGBM",
    "LightGBM_H20": "LightGBM",
    "LightGBM_H20M_RG": "LightGBM",
    "ExtraTrees_MKT16O": "ExtraTrees",
    "ExtraTrees_MKT18O": "ExtraTrees",
    "LightGBM_MKT0": "LightGBM",
    "ExtraTrees_MKT0": "ExtraTrees",
    "ExtraTrees_MKT9": "ExtraTrees",
    "ExtraTrees_MKT18": "ExtraTrees",
    "LightGBM_MKT16": "LightGBM",
    "TabM_MKT16": "TabM",
    "ALSTM_MKT16": "ALSTM",
    "ModernNCA_MKT16O": "ModernNCA",
    "MASTER_MKT16O": "MASTER",
    "MASTER_RESID3_MKT16O": "MASTER",
    "LightGBM_NOTECH_MKT16O": "LightGBM",
    "LightGBM_CHIPFUND_MKT16O": "LightGBM",
    "LightGBM_H20_MKT16O": "LightGBM",
    "LightGBM_NOETF_CRASH": "LightGBM",
}

# Pre-merge expected `(base_family, variant, data_transform)` contract used ONLY for V3/D7 variant aliases
# not yet present in live `services.alpha_model_roster.R33_VARIANT_CHALLENGER_BASE`. Once an alias is in
# live `R33_VARIANT_CHALLENGER_BASE`, controller `_variant_metadata_blocker` is authoritative (CR r4 F7).
_PREMERGE_VARIANT_IDENTITY: Mapping[str, tuple[str, str, str]] = {
    "LightGBM_NOTECH": ("LightGBM", "notech", "market_block:mkt16+feature_pool:notech38+daily_rank_gauss"),
    "LightGBM_NOTECHM_RG": ("LightGBM", "notech", "market_block:mkt16+feature_pool:notech38+daily_rank_gauss"),
    "LightGBM_CHIPFUND": ("LightGBM", "chipfund", "market_block:mkt16+feature_pool:chipfund21+daily_rank_gauss"),
    "LightGBM_CHIPFUNDM_RG": ("LightGBM", "chipfund", "market_block:mkt16+feature_pool:chipfund21+daily_rank_gauss"),
    "LightGBM_H20": ("LightGBM", "h20", "label_horizon:20+market_block:mkt16+feature_pool:all131+daily_rank_gauss"),
    "LightGBM_H20M_RG": ("LightGBM", "h20", "label_horizon:20+market_block:mkt16+feature_pool:all131+daily_rank_gauss"),
    "MASTER_RESID3": ("MASTER", "resid3", "label_resid3"),
    "MASTER_MKT16_RESID3": ("MASTER", "resid3", "label_resid3"),
    "LightGBM_NOTECH_MKT16O": ("LightGBM", "notech_mkt16o", "market_block:mkt16o+feature_pool:notech38+daily_rank_gauss"),
    "LightGBM_CHIPFUND_MKT16O": ("LightGBM", "chipfund_mkt16o", "market_block:mkt16o+feature_pool:chipfund21+daily_rank_gauss"),
    "LightGBM_H20_MKT16O": ("LightGBM", "h20_mkt16o", "label_horizon:20+market_block:mkt16o+feature_pool:all131+daily_rank_gauss"),
    "MASTER_RESID3_MKT16O": ("MASTER", "resid3_mkt16o", "label_resid3+market_block:mkt16o"),
    "LightGBM_NOETF_CRASH": ("LightGBM", "noetf_crash", "exclude_etf+stock_block:crash_ld5"),
}


def _names_sha256(names: Sequence[str]) -> str:
    return hashlib.sha256(json.dumps([str(c) for c in names], separators=(",", ":")).encode("utf-8")).hexdigest()


def symbols_sha256(symbols: Sequence[str]) -> str:
    """Deterministic SHA-256 digest of a model's expected symbol list."""
    return hashlib.sha256(
        json.dumps([str(s).strip() for s in symbols], separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def extract_alias_expected_symbols(
    fixture_payload: Mapping[str, Any],
    alias: str,
) -> tuple[str, ...]:
    """Extract and validate a model's exact expected symbol list from `by_alias.<alias>` (or top-level fallback).

    Fail-closed on empty fixture, missing symbols, < MIN_SERVING_FIXTURE_ROWS, blank entries,
    or duplicate symbols.
    """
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
    if len(set(symbols)) != len(symbols):
        raise ValueError(f"serving_fixture_duplicate_symbols:{alias}")
    return tuple(symbols)


def _is_valid_iso_date(value: Any) -> bool:
    text = str(value or "").strip()
    if len(text) != 10:
        return False
    try:
        date.fromisoformat(text)
    except ValueError:
        return False
    return True


def _safe_is_file(path: Path) -> bool:
    """Return True iff `path` is a readable file; treat `OSError` (e.g. `PermissionError`) as absent (CR r4 F1)."""
    try:
        return path.is_file()
    except OSError:
        return False


def _safe_is_dir(path: Path) -> bool:
    """Return True iff `path` is an accessible directory; treat `OSError` as absent."""
    try:
        return path.is_dir()
    except OSError:
        return False


def _ensure_container_runtime_paths() -> Path:
    """Place mounted `/root` (or isolated container root / local repo dirs) on `sys.path`.

    Never requires `<root>/ml-controller` to exist inside a Modal container.
    """
    container_root = Path(__file__).resolve().parents[3]
    candidates = [
        container_root,
        container_root / "ml-service",
        container_root / "ml-controller",
    ]
    for candidate in candidates:
        if _safe_is_dir(candidate):
            c_str = str(candidate)
            if c_str not in sys.path:
                sys.path.insert(0, c_str)
    return container_root


def _verify_container_mounts(container_root: Path) -> None:
    """Fail closed if required prod-aligned Modal mounts (`app`, `services`, `data/feature_registry`) are missing."""
    from app import serving_resolver  # noqa: PLC0415

    if not hasattr(serving_resolver, "ARTIFACT_EXTENSIONS"):
        raise RuntimeError("serving_resolver_missing_artifact_extensions")

    import services.alpha_model_roster as _roster  # noqa: PLC0415

    if not hasattr(_roster, "R33_SLOT_ORDER"):
        raise RuntimeError("services_alpha_model_roster_invalid")

    # CR r4 F1: Only inspect `container_root` (inside Modal `container_root` IS `/root`); never probe
    # host `/root` directly, and treat `OSError` / `PermissionError` as unavailable.
    registry_path = container_root / "data" / "feature_registry" / "unified_feature_registry_v1.json"
    if not _safe_is_file(registry_path):
        raise RuntimeError(
            "formal137_registry_unavailable:missing_mounted_data_feature_registry:"
            f"{container_root / 'data' / 'feature_registry'}"
        )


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

    symbols = list(extract_alias_expected_symbols(fixture_payload, alias))

    dates_raw = scoped.get("dates")
    if not isinstance(dates_raw, list):
        top_dates = fixture_payload.get("dates")
        if isinstance(top_dates, list) and len(top_dates) == len(symbols):
            dates_raw = top_dates
    if isinstance(dates_raw, list):
        if len(dates_raw) != len(symbols):
            raise ValueError(f"serving_fixture_dates_length_mismatch:{alias}")
        dates = [str(d)[:10] for d in dates_raw]
    else:
        sw = scoped.get("serving_window") if isinstance(scoped.get("serving_window"), Mapping) else {}
        top_dates = fixture_payload.get("dates")
        fallback_date = (
            str(top_dates[0])[:10]
            if isinstance(top_dates, list) and top_dates and str(top_dates[0] or "").strip()
            else ""
        )
        as_of = str(
            scoped.get("signal_date")
            or scoped.get("as_of")
            or sw.get("signal_date")
            or fixture_payload.get("signal_date")
            or fixture_payload.get("as_of")
            or fallback_date
            or ""
        ).strip()[:10]
        if not as_of:
            raise ValueError(f"serving_fixture_dates_or_as_of_missing:{alias}")
        dates = [as_of] * len(symbols)

    return scoped, dates, symbols


def _resolve_expected_universe(
    scoped: Mapping[str, Any],
    fixture_payload: Mapping[str, Any],
    *,
    symbols: Sequence[str],
) -> tuple[list[str], int]:
    """Resolve `expected_universe_symbols` and `min_universe_size` for live RG serving guards (CR r4 F6).

    Fail-closed:
    - `expected_universe_symbols` is MANDATORY (NEVER falls back to the fixture's own `symbols`).
      M1-c must export the serving-day symbol universe independently.
    - `min_universe_size`, if supplied, MUST be >= `len(set(expected_universe_symbols))`.
    """
    del symbols  # Never self-certify expected_universe_symbols from fixture symbols!
    raw_exp = scoped.get("expected_universe_symbols")
    if raw_exp is None:
        raw_exp = fixture_payload.get("expected_universe_symbols")
    if raw_exp is None:
        raise ValueError("serving_fixture_expected_universe_symbols_missing")
    if not isinstance(raw_exp, list) or not raw_exp:
        raise ValueError("serving_fixture_expected_universe_symbols_invalid")
    expected_symbols = [str(s or "").strip() for s in raw_exp]
    if any(not s for s in expected_symbols):
        raise ValueError("serving_fixture_expected_universe_blank_symbol")
    unique_expected_len = len(set(expected_symbols))
    if unique_expected_len < MIN_SERVING_FIXTURE_ROWS:
        raise ValueError(
            f"serving_fixture_expected_universe_too_small:actual={unique_expected_len}:min={MIN_SERVING_FIXTURE_ROWS}"
        )

    raw_min = scoped.get("min_universe_size")
    if raw_min is None:
        raw_min = fixture_payload.get("min_universe_size")
    if raw_min is not None:
        if isinstance(raw_min, bool) or not isinstance(raw_min, int) or raw_min < 1:
            raise ValueError(f"serving_fixture_min_universe_size_invalid:{raw_min!r}")
        if raw_min < unique_expected_len:
            raise ValueError(
                f"serving_fixture_min_universe_size_below_expected:min={raw_min}:expected_len={unique_expected_len}"
            )
        min_universe_size = int(raw_min)
    else:
        min_universe_size = unique_expected_len

    return expected_symbols, min_universe_size


def _resolve_raw_tabular_matrix(
    scoped: Mapping[str, Any],
    fixture_payload: Mapping[str, Any],
    *,
    alias: str,
    expected_rows: int,
) -> tuple[np.ndarray, list[str]]:
    """Extract raw pre-transform 2D feature matrix and column names for `serving_transform_batch`."""
    raw_features = scoped.get("features")
    if raw_features is None:
        raw_features = fixture_payload.get("features")
    if raw_features is None:
        raise ValueError(f"serving_fixture_features_missing:{alias}")

    feature_names_fixture = scoped.get("feature_names") or fixture_payload.get("feature_names")
    x_arr = np.asarray(raw_features, dtype=np.float64)
    if x_arr.ndim != 2 or x_arr.shape[0] != expected_rows or x_arr.shape[1] < 1:
        raise ValueError(f"serving_fixture_features_shape_invalid:{alias}:{x_arr.shape}")
    if not isinstance(feature_names_fixture, list) or len(feature_names_fixture) != x_arr.shape[1]:
        raise ValueError(f"serving_fixture_raw_feature_names_missing:{alias}")
    return x_arr, [str(c) for c in feature_names_fixture]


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


def _run_controller_metadata_blocker(
    *,
    alias: str,
    base_family: str | None,
    metadata: Mapping[str, Any],
) -> dict[str, Any]:
    """Call live controller metadata blocker directly (CR r5 F4; never re-implement rules).

    Matches `ml-service/app/serving_resolver.py`:
    - `ALSTM` -> `alstm_metadata_blocker(metadata)`
    - `ModernNCA` -> `modernnca_metadata_blocker(metadata)`
    - `MASTER` -> `master_metadata_blocker(metadata)`
    - Challengers & variants -> `market_challenger_metadata_blocker(alias, metadata)`
    - Missing blocker function or alias not yet in live `R33_CHALLENGER_BASE` -> `status="unverified"`
      so G-C2 fails closed (cannot PASS) until the required PR lands.
    """
    _ensure_container_runtime_paths()
    from services import active8_release_model_profiles as profiles  # noqa: PLC0415
    from services import alpha_model_roster as roster  # noqa: PLC0415

    clean_alias = str(alias or "").strip()
    eff_base = str(base_family or _ALIAS_TO_BASE_FAMILY.get(clean_alias) or "").strip()
    meta_dict = dict(metadata) if isinstance(metadata, Mapping) else {}

    if clean_alias == "ALSTM":
        fn_name = "alstm_metadata_blocker"
        fn = getattr(profiles, fn_name, None)
        if fn is None:
            return {
                "status": "unverified",
                "blocker_fn": fn_name,
                "blocker": None,
                "reason": f"blocker_function_not_merged:{fn_name}",
            }
        err = fn(meta_dict)
        if err is not None:
            return {
                "status": "blocked",
                "blocker_fn": fn_name,
                "blocker": str(err),
                "reason": f"controller_metadata_blocked:{fn_name}:{err}",
            }
        return {"status": "passed", "blocker_fn": fn_name, "blocker": None, "reason": None}

    if clean_alias in ("ModernNCA", "ModernNCA_CHIPFUNDM"):
        fn_name = "modernnca_metadata_blocker"
        fn = getattr(profiles, fn_name, None)
        if fn is None:
            return {
                "status": "unverified",
                "blocker_fn": fn_name,
                "blocker": None,
                "reason": f"blocker_function_not_merged:{fn_name}",
            }
        err = fn(meta_dict)
        if err is not None:
            return {
                "status": "blocked",
                "blocker_fn": fn_name,
                "blocker": str(err),
                "reason": f"controller_metadata_blocked:{fn_name}:{err}",
            }
        return {"status": "passed", "blocker_fn": fn_name, "blocker": None, "reason": None}

    if clean_alias in ("MASTER", "MASTER_MKT16_5D"):
        fn_name = "master_metadata_blocker"
        fn = getattr(profiles, fn_name, None)
        if fn is None:
            return {
                "status": "unverified",
                "blocker_fn": fn_name,
                "blocker": None,
                "reason": f"blocker_function_not_merged:{fn_name}",
            }
        err = fn(meta_dict)
        if err is not None:
            return {
                "status": "blocked",
                "blocker_fn": fn_name,
                "blocker": str(err),
                "reason": f"controller_metadata_blocked:{fn_name}:{err}",
            }
        return {"status": "passed", "blocker_fn": fn_name, "blocker": None, "reason": None}

    challenger_base = getattr(roster, "R33_CHALLENGER_BASE", {})
    is_challenger_or_variant = (clean_alias in challenger_base) or (bool(eff_base) and clean_alias != eff_base)
    if is_challenger_or_variant:
        fn_name = "market_challenger_metadata_blocker"
        fn = getattr(profiles, fn_name, None)
        if fn is None:
            return {
                "status": "unverified",
                "blocker_fn": fn_name,
                "blocker": None,
                "reason": f"blocker_function_not_merged:{fn_name}",
            }
        if clean_alias not in challenger_base:
            return {
                "status": "unverified",
                "blocker_fn": fn_name,
                "blocker": "not_a_challenger",
                "reason": f"challenger_not_in_controller_roster:{clean_alias}",
            }
        err = fn(clean_alias, meta_dict)
        if err is not None:
            return {
                "status": "blocked",
                "blocker_fn": fn_name,
                "blocker": str(err),
                "reason": f"controller_metadata_blocked:{fn_name}:{err}",
            }
        return {"status": "passed", "blocker_fn": fn_name, "blocker": None, "reason": None}

    return {"status": "not_applicable", "blocker_fn": None, "blocker": None, "reason": None}


def _run_serving_artifact_block_reason(
    *,
    alias: str,
    metadata: Mapping[str, Any],
    artifact_filename: str | None = None,
    artifact_sha256: str | None = None,
) -> dict[str, Any]:
    """Call live `app.serving_resolver._artifact_block_reason` directly (Card #917 / PR #802 S1).

    Never duplicates serving_resolver rules: populates the fixed valid `model_artifact_registry`
    fields (`state="production"`, `offline_gate_decision="PASS"`, `live_gate_status="ok"`,
    `candidate_type="oof_full_fit_release"`, valid checksum/paths/artifact_id) alongside the
    actual model `metadata` and delegates strictly to `serving_resolver._artifact_block_reason`.

    Fail-closed:
    - If `serving_resolver._artifact_block_reason` is missing or `alias` is not yet present in
      live `serving_resolver.SERVABLE_MODELS` (e.g., pre-merge tree), returns `status="unverified"`
      so G-C2 cannot pass vacuously (because `_artifact_block_reason` skips the `SERVABLE_MODELS`
      metadata block for models outside `SERVABLE_MODELS`).
    """
    _ensure_container_runtime_paths()
    from app import serving_resolver  # noqa: PLC0415

    clean_alias = str(alias or "").strip()
    meta_dict = dict(metadata) if isinstance(metadata, Mapping) else {}
    fn = getattr(serving_resolver, "_artifact_block_reason", None)
    if fn is None:
        return {
            "status": "unverified",
            "blocker_fn": "_artifact_block_reason",
            "blocker": None,
            "reason": "blocker_function_not_merged:_artifact_block_reason",
        }

    servable_models = getattr(serving_resolver, "SERVABLE_MODELS", frozenset())
    if clean_alias not in servable_models:
        return {
            "status": "unverified",
            "blocker_fn": "_artifact_block_reason",
            "blocker": "model_not_in_servable_models",
            "reason": f"model_not_in_serving_resolver_servable_models:{clean_alias}",
        }

    version = str(meta_dict.get("version") or "v-rehearsal-gc2").strip() or "v-rehearsal-gc2"
    artifact_id = str(meta_dict.get("artifact_id") or f"rehearsal-{clean_alias}-{version}").strip()
    folder = clean_alias.lower().replace("-", "_")

    # Resolve valid sha256 checksum (prefer real loaded artifact digest, then metadata, else fixed valid digest).
    raw_sha = str(
        artifact_sha256
        or meta_dict.get("checksum")
        or meta_dict.get("artifact_checksum")
        or ""
    ).strip().lower().removeprefix("sha256:")
    if len(raw_sha) == 64 and all(ch in "0123456789abcdef" for ch in raw_sha):
        eff_checksum = f"sha256:{raw_sha}"
    else:
        eff_checksum = "sha256:" + ("0" * 64)

    # Resolve artifact_path: when live `ALLOWED_ARTIFACT_EXTENSIONS` is present (C13 Stage 1+), pass the
    # real artifact filename/path extension so invalid extensions are also caught; on pre-C13 trees where
    # `ARTIFACT_EXTENSIONS` only declares `.joblib` for trees, use the fixed valid registry extension.
    default_ext = str(getattr(serving_resolver, "ARTIFACT_EXTENSIONS", {}).get(clean_alias) or "joblib").strip().lower()
    raw_art_hint = str(artifact_filename or meta_dict.get("artifact_path") or "").strip()
    if hasattr(serving_resolver, "ALLOWED_ARTIFACT_EXTENSIONS") and raw_art_hint:
        artifact_path = raw_art_hint if "/" in raw_art_hint else f"universal/{folder}/{raw_art_hint}"
    else:
        artifact_path = f"universal/{folder}/{version}.{default_ext}"

    metadata_path = str(meta_dict.get("metadata_path") or f"universal/{folder}/metadata_{version}.json").strip()

    registry_artifact: dict[str, Any] = {
        "artifact_id": artifact_id,
        "model_name": clean_alias,
        "version": version,
        "candidate_type": "oof_full_fit_release",
        "state": "production",
        "artifact_path": artifact_path,
        "metadata_path": metadata_path,
        "checksum": eff_checksum,
        "offline_gate_decision": "PASS",
        "live_gate_status": "ok",
        "metadata": meta_dict,
    }
    try:
        block_reason = fn(registry_artifact, model_name=clean_alias, artifact_role="direct_alpha")
    except ImportError as exc:
        return {
            "status": "unverified",
            "blocker_fn": "_artifact_block_reason",
            "blocker": None,
            "reason": f"blocker_dependency_not_merged:{exc}",
        }
    if block_reason is not None:
        return {
            "status": "blocked",
            "blocker_fn": "_artifact_block_reason",
            "blocker": str(block_reason),
            "reason": f"serving_artifact_blocked:{block_reason}",
        }
    return {
        "status": "passed",
        "blocker_fn": "_artifact_block_reason",
        "blocker": None,
        "reason": None,
    }


def _verify_variant_challenger_receipt(
    *,
    alias: str,
    base_family: str | None,
    metadata: Mapping[str, Any],
    require_rg_step: bool,
) -> tuple[bool, Mapping[str, Any] | None, list[Mapping[str, Any]]]:
    """Validate real `metadata.variant_challenger` & `receipt` strictly matching controller `_variant_metadata_blocker` (CR r4 F7).

    - Whenever `alias` is registered in live `services.alpha_model_roster.R33_VARIANT_CHALLENGER_BASE`,
      delegates directly to controller `services.active8_release_model_profiles._variant_metadata_blocker`
      (and verifies `VARIANT_DATA_TRANSFORMS[variant]`).
    - For pre-merge V3/D7 aliases not yet in live `R33_VARIANT_CHALLENGER_BASE`, enforces exact expected
      `(base_model, variant, data_transform)` from `_PREMERGE_VARIANT_IDENTITY` — NEVER allows an alias
      to self-certify a different variant's transform (e.g. `LightGBM_NOTECH` with `CHIPFUND` transform).
    - Any unrecognized alias fails closed.
    """
    vc = metadata.get("variant_challenger")
    if not isinstance(vc, Mapping):
        return False, None, []

    _ensure_container_runtime_paths()
    from services.active8_release_model_profiles import (  # noqa: PLC0415
        VARIANT_DATA_TRANSFORMS,
        _variant_metadata_blocker,
    )
    from services.alpha_model_roster import R33_VARIANT_CHALLENGER_BASE  # noqa: PLC0415

    if alias in R33_VARIANT_CHALLENGER_BASE:
        blocker = _variant_metadata_blocker(alias, dict(metadata))
        if blocker is not None:
            return False, None, []
        expected_base, expected_variant = R33_VARIANT_CHALLENGER_BASE[alias]
        expected_transform = str(VARIANT_DATA_TRANSFORMS.get(expected_variant) or "").strip()
        if not expected_transform:
            return False, None, []
    elif alias in _PREMERGE_VARIANT_IDENTITY:
        expected_base, expected_variant, expected_transform = _PREMERGE_VARIANT_IDENTITY[alias]
    else:
        return False, None, []

    if str(vc.get("schema_version") or "") != _VARIANT_ARTIFACT_SCHEMA:
        return False, None, []
    if str(vc.get("alias") or "") != alias:
        return False, None, []
    if str(metadata.get("model_name") or "").strip() != alias:
        return False, None, []
    if str(vc.get("base_model") or "") != expected_base:
        return False, None, []
    if base_family and base_family != expected_base:
        return False, None, []
    if str(vc.get("variant") or "").strip() != expected_variant:
        return False, None, []
    data_transform = str(vc.get("data_transform") or "").strip()
    if data_transform != expected_transform:
        return False, None, []

    receipt = vc.get("receipt")
    if not isinstance(receipt, Mapping):
        return False, None, []
    if str(receipt.get("transform") or "").strip() != expected_transform:
        return False, None, []
    rows_out = receipt.get("rows_out")
    if isinstance(rows_out, bool) or not isinstance(rows_out, int) or rows_out <= 0:
        return False, None, []

    expected_steps = [s.strip() for s in expected_transform.split("+") if s.strip()]
    if not expected_steps:
        return False, None, []

    raw_step_receipts = receipt.get("step_receipts")
    step_receipts: list[Mapping[str, Any]] = []
    if isinstance(raw_step_receipts, list):
        step_receipts = [sr for sr in raw_step_receipts if isinstance(sr, Mapping)]

    if len(expected_steps) > 1 or require_rg_step:
        if not isinstance(raw_step_receipts, list) or len(step_receipts) != len(raw_step_receipts):
            return False, None, []
        actual_steps = [str(sr.get("transform") or sr.get("step") or "").strip() for sr in step_receipts]
        if actual_steps != expected_steps:
            return False, None, []
        if require_rg_step and "daily_rank_gauss" not in expected_steps:
            return False, None, []

    return True, receipt, step_receipts


def _verify_official_flow_metadata(
    *,
    alias: str,
    metadata: Mapping[str, Any],
    checkpoint_payload: Mapping[str, Any] | None,
    step_receipts: Sequence[Mapping[str, Any]],
) -> tuple[bool, str | None]:
    """Verify real official_flow contract (`market_conditioner.arm` in mkt16o/mkt18o + official columns)."""
    raw_meta_feats = metadata.get("feature_names")
    if not isinstance(raw_meta_feats, list) or not raw_meta_feats:
        return False, None
    meta_feats = [str(f) for f in raw_meta_feats]
    if not set(_OFFICIAL_FLOW_REQUIRED_FEATURES).issubset(set(meta_feats)):
        return False, None

    if alias.endswith("_MKT16O"):
        allowed_arms = frozenset({"mkt16o"})
    elif alias.endswith("_MKT18O"):
        allowed_arms = frozenset({"mkt18o"})
    else:
        allowed_arms = _OFFICIAL_FLOW_ARMS

    # Primary owner: `metadata.market_conditioner` produced by `artifact_conditioner_metadata`.
    mc = metadata.get("market_conditioner")
    if mc is not None:
        if not isinstance(mc, Mapping):
            return False, None
        if str(mc.get("schema_version") or "") != _MARKET_CONDITIONER_ARTIFACT_SCHEMA:
            return False, None
        if str(mc.get("alias") or "") != alias:
            return False, None
        mc_arm = str(mc.get("arm") or "").strip().lower()
        if mc_arm not in allowed_arms:
            return False, None
        mc_feats_raw = mc.get("feature_names")
        if not isinstance(mc_feats_raw, list) or [str(f) for f in mc_feats_raw] != meta_feats:
            return False, None
        mc_receipt = mc.get("receipt")
        if not isinstance(mc_receipt, Mapping):
            return False, None
        if str(mc_receipt.get("arm") or "").strip().lower() != mc_arm:
            return False, None
        if str(mc_receipt.get("feature_names_sha256") or "") != _names_sha256(meta_feats):
            return False, None
        return True, mc_arm

    # Secondary owner (PR-2b variants/ModernNCA where market_arm lives in variant chain or transform_config).
    for sr in step_receipts:
        tx = str(sr.get("transform") or sr.get("step") or "").strip().lower()
        for arm in allowed_arms:
            if tx == f"market_block:{arm}":
                return True, arm
    tcfg = (
        checkpoint_payload.get("transform_config")
        if isinstance(checkpoint_payload, Mapping) and isinstance(checkpoint_payload.get("transform_config"), Mapping)
        else (metadata.get("transform_config") if isinstance(metadata.get("transform_config"), Mapping) else {})
    )
    tcfg_arm = str(tcfg.get("market_arm") or "").strip().lower()
    if tcfg_arm in allowed_arms:
        return True, tcfg_arm

    return False, None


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
    base_family: str | None = None,
    rg_universe_complete_verified: bool | None = None,
    artifact_filename: str | None = None,
    artifact_sha256: str | None = None,
) -> dict[str, Any]:
    """Extract V3 table invariants strictly from real loaded objects, real metadata contracts, and live serving."""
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

    # CR r5 F4: Call live controller metadata blocker directly and record result in receipt (never re-implement rules!).
    eff_base = base_family or _ALIAS_TO_BASE_FAMILY.get(alias)
    controller_check = _run_controller_metadata_blocker(
        alias=alias,
        base_family=eff_base,
        metadata=metadata,
    )
    invariants["controller_metadata_check"] = controller_check

    # Card #917 / PR #802 S1: Call live `app.serving_resolver._artifact_block_reason` directly (never duplicate rules!).
    serving_check = _run_serving_artifact_block_reason(
        alias=alias,
        metadata=metadata,
        artifact_filename=artifact_filename,
        artifact_sha256=artifact_sha256,
    )
    invariants["serving_artifact_check"] = serving_check

    # MASTER metadata check (#13/#14): delegated strictly to controller blocker (NO naive 2-field check!).
    if eff_base == "MASTER" and controller_check["status"] == "passed":
        invariants["master_metadata_verified"] = True

    # Real variant_challenger receipt checks (#14 MASTER_RESID3, #15-#17 LightGBM RG/H20).
    # CR r4 F7: NO `checkpoint_payload.target == 'resid3'` bypass when `variant_challenger` is missing!
    vc_ok_any, _vc_rec_any, vc_steps_any = _verify_variant_challenger_receipt(
        alias=alias,
        base_family=eff_base,
        metadata=metadata,
        require_rg_step=False,
    )
    if vc_ok_any:
        invariants["variant_metadata_verified"] = True

    vc_ok_rg, vc_rec_rg, vc_steps_rg = _verify_variant_challenger_receipt(
        alias=alias,
        base_family=eff_base,
        metadata=metadata,
        require_rg_step=True,
    )
    if vc_ok_rg and vc_rec_rg is not None:
        invariants["transform_receipt_verified"] = True
        invariants["variant_transform"] = str(vc_rec_rg.get("transform") or "")

    # RG universe completeness (#12 ModernNCA, #15-#17 LightGBM RG): ONLY set from live serving verification!
    if rg_universe_complete_verified is True:
        invariants["rg_universe_complete"] = True

    # H20 (#17): strictly from real `label_horizon:20` step receipt inside `variant_challenger.receipt.step_receipts`.
    all_step_receipts = vc_steps_rg or vc_steps_any
    for sr in all_step_receipts:
        tx_name = str(sr.get("transform") or sr.get("step") or "").strip()
        if tx_name.startswith("label_horizon:"):
            raw_horizon = sr.get("horizon")
            if not isinstance(raw_horizon, bool) and isinstance(raw_horizon, int):
                invariants["label_horizon_days"] = int(raw_horizon)
            lkd_max = str(sr.get("label_known_date_max") or "").strip()
            if _is_valid_iso_date(lkd_max):
                invariants["label_known_date_max"] = lkd_max
                invariants["label_known_dates_verified"] = True
            break

    # Official flow (#18 ExtraTrees_MKT16O/18O & PR-2b *_MKT16O): real `market_conditioner.arm` + official columns.
    official_ok, official_arm = _verify_official_flow_metadata(
        alias=alias,
        metadata=metadata,
        checkpoint_payload=checkpoint_payload,
        step_receipts=all_step_receipts,
    )
    if official_ok:
        invariants["official_flow_block_present"] = True
        if official_arm:
            invariants["market_conditioner_arm"] = official_arm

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
) -> tuple[np.ndarray, int | None, str, dict[str, Any] | None, int | None, bool | None]:
    """Load real `.pt` artifact via live SHA serving modules (`weights_only=True`) and run serving forward."""
    import torch  # noqa: PLC0415
    from app.torch_safe_load import load_torch_checkpoint_safe  # noqa: PLC0415

    # 1. ModernNCA: live `app.modernnca_family.load_artifact_bytes` + `predict_serving_universe` (enforces RG universe!).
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
        eff_feat_names = feat_names or bundle_feats
        if not eff_feat_names or len(eff_feat_names) != int(x_arr.shape[1]):
            raise ValueError(f"modernnca_feature_names_mismatch:{alias}")
        expected_universe_symbols, min_universe_size = _resolve_expected_universe(
            scoped,
            fixture_payload,
            symbols=symbols,
        )
        results, _serving_receipt = modernnca_family.predict_serving_universe(
            bundle,
            x_arr,
            signal_date=dates[0],
            symbols=symbols,
            feature_names=eff_feat_names,
            expected_universe_symbols=expected_universe_symbols,
            min_universe_size=min_universe_size,
            device=device,
        )
        by_sym = {str(r.get("symbol") or ""): r for r in results if isinstance(r, Mapping)}
        ordered_scores: list[float] = []
        for sym in symbols:
            row = by_sym.get(sym)
            if not row or row.get("available") is not True or row.get("raw_score") is None:
                err = row.get("error") if isinstance(row, Mapping) else "missing"
                raise RuntimeError(f"modernnca_serving_prediction_failed:{alias}:{sym}:{err}")
            ordered_scores.append(float(row["raw_score"]))
        return (
            np.asarray(ordered_scores, dtype=np.float64),
            len(bundle_feats) or int(x_arr.shape[1]),
            "app.modernnca_family.load_artifact_bytes+predict_serving_universe",
            bundle,
            None,
            True,  # predict_serving_universe passed expected_universe_symbols without variant_rg_universe_incomplete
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
        ordered_scores = []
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
            None,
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
                None,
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
                    raise RuntimeError(
                        f"timexer_predict_asof_unavailable:{alias}:{sym}:{row.get('reason') if row else 'missing'}"
                    )
                ordered_scores.append(float(row["raw_score"]))
            return (
                np.asarray(ordered_scores, dtype=np.float64),
                None,
                "app.timexer_runtime.load_checkpoint+predict_asof",
                {"settings": settings, "variant": expected_variant},
                int(settings.get("seq_len")) if settings.get("seq_len") is not None else None,
                None,
            )
        raise ValueError(f"timexer_fixture_inputs_missing:{alias}")

    # Load torch checkpoint strictly via weights_only=True.
    payload = load_torch_checkpoint_safe(io.BytesIO(artifact_bytes), map_location="cpu")
    if not isinstance(payload, dict):
        raise RuntimeError(f"torch_checkpoint_not_dict:{alias}")

    architecture = payload.get("architecture")
    if not isinstance(architecture, Mapping):
        architecture = metadata.get("architecture") if isinstance(metadata.get("architecture"), Mapping) else {}
    embedded_meta = payload.get("metadata") if isinstance(payload.get("metadata"), Mapping) else {}
    effective_meta = {**dict(embedded_meta), **dict(metadata)}

    # 5. GNN via live SHA formal loader `app.gnn_batch_runtime.load_graphsage_artifact_from_payload`
    # + `predict_graphsage_scores` (supports 3-seed `seeds` format with no top-level `state_dict`
    # as well as legacy single-seed artifacts without duplicating validation logic).
    if base_family == "GNN":
        from app.gnn_batch_runtime import (  # noqa: PLC0415
            load_graphsage_artifact_from_payload,
            predict_graphsage_scores,
        )

        x_arr, _ = _resolve_tabular_matrix(
            scoped,
            fixture_payload,
            alias=alias,
            metadata=effective_meta,
            expected_rows=len(symbols),
        )
        art = load_graphsage_artifact_from_payload(
            payload,
            metadata=dict(metadata),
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
        return scores, feat_count, "app.gnn_batch_runtime.predict_graphsage_scores", payload, None, None

    state_dict = payload.get("state_dict")
    if not isinstance(state_dict, Mapping) or not state_dict:
        raise RuntimeError(f"torch_checkpoint_missing_state_dict:{alias}")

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
        return scores, feat_count, "app.tabm_batch_runtime.predict_tabm_scores", payload, None, None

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
            raw_expected_sessions = scoped.get("expected_sessions")
            if raw_expected_sessions is None:
                raw_expected_sessions = fixture_payload.get("expected_sessions")
            if (
                not isinstance(raw_expected_sessions, list)
                or not raw_expected_sessions
                or any(not isinstance(d, str) or not d.strip() for d in raw_expected_sessions)
            ):
                raise RuntimeError(
                    f"alstm_serving_fixture_expected_sessions_missing:{alias}:"
                    "fixture must supply non-empty expected_sessions from full-market price_session_dates(close.parquet)"
                )
            results, _receipt = fam.predict_payloads(
                model,
                dict(norm),
                alstm_payloads,
                signal_date=dates[0],
                expected_sessions=list(raw_expected_sessions),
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
                None,
            )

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
        return scores, expected_width, "app.alstm_family.build_model+input_normalization", payload, fam.SEQ_LEN, None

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

    Uses mounted `/root/app`, `/root/services`, and `/root/data/feature_registry` (or local repo
    in offline tests) with ZERO dependency on `ml-controller/` or `verify_publish`.
    """
    started = time.monotonic()
    container_root = _ensure_container_runtime_paths()

    alias = str(request_item.get("alias") or "").strip()
    if not alias:
        raise ValueError("modal_container_missing_alias")
    base_family = str(request_item.get("base_family") or "").strip()
    if not base_family:
        base_family = _ALIAS_TO_BASE_FAMILY.get(alias, "")
    if not base_family:
        raise ValueError(f"unknown_model_type:{alias!r}")

    # Obtain real artifact bytes & metadata bytes (inline RPC bytes, mounted Volume file, or local path).
    artifact_bytes = request_item.get("artifact_bytes")
    artifact_filename = str(request_item.get("artifact_filename") or "").strip()
    artifact_volume_path_str = str(request_item.get("artifact_volume_path") or "").strip()
    artifact_path_str = str(request_item.get("artifact_path") or "").strip()
    if artifact_bytes is None:
        if artifact_volume_path_str:
            if not str(request_item.get("artifact_sha256") or "").strip():
                raise ValueError(f"artifact_volume_sha256_missing:{alias}")
            art_p = Path(artifact_volume_path_str)
            if not art_p.is_file():
                raise FileNotFoundError(f"missing_artifact_volume_file:{alias}:{artifact_volume_path_str}")
            artifact_bytes = art_p.read_bytes()
            if not artifact_filename:
                artifact_filename = art_p.name
        else:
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

    # Verify all required prod-aligned mounts (`app`, `services`, `data/feature_registry`) are present.
    _verify_container_mounts(container_root)

    fixture_payload = request_item.get("fixture_payload")
    if fixture_payload is None:
        fx_vol_path_str = str(
            request_item.get("fixture_volume_path") or request_item.get("fixture_file_path") or ""
        ).strip()
        if not fx_vol_path_str:
            raise ValueError(f"serving_fixture_missing:{alias}")
        fx_p = Path(fx_vol_path_str)
        if not fx_p.is_file():
            raise FileNotFoundError(f"missing_fixture_volume_file:{alias}:{fx_vol_path_str}")
        raw_fx_bytes = fx_p.read_bytes()
        expected_fx_sha = str(request_item.get("fixture_sha256") or "").strip().lower().removeprefix("sha256:")
        if not expected_fx_sha:
            raise ValueError(f"fixture_volume_sha256_missing:{alias}")
        actual_fx_sha = hashlib.sha256(raw_fx_bytes).hexdigest()
        if actual_fx_sha != expected_fx_sha:
            raise RuntimeError(f"fixture_sha256_mismatch_in_container:{alias}")
        if fx_p.name.lower().endswith(".gz"):
            raw_fx_bytes = gzip.decompress(raw_fx_bytes)
        fixture_payload = json.loads(raw_fx_bytes.decode("utf-8").lstrip("\ufeff"))
    if not isinstance(fixture_payload, Mapping):
        raise ValueError(f"serving_fixture_missing:{alias}")
    scoped, dates, symbols = _resolve_fixture_scope(fixture_payload, alias=alias)

    lower_name = artifact_filename.lower()
    checkpoint_payload: dict[str, Any] | None = None
    weights_only_loaded: bool | None = None
    feature_count_loaded: int | None = None
    history_sessions_loaded: int | None = None
    rg_universe_complete_verified: bool | None = None
    model_obj: Any = None
    loaded_via = ""

    if lower_name.endswith((".txt", ".npz", ".joblib")):
        from app.artifact_runtime_versions import load_tree_artifact_with_health  # noqa: PLC0415

        vc_meta = metadata.get("variant_challenger") if isinstance(metadata.get("variant_challenger"), Mapping) else {}
        vc_steps = [s.strip() for s in str(vc_meta.get("data_transform") or "").split("+") if s.strip()]
        needs_rg_serving_transform = (
            bool(request_item.get("requires_rg_transform_checks"))
            or ("daily_rank_gauss" in vc_steps)
            or (alias in _RG_VARIANT_ALIASES)
        )

        if needs_rg_serving_transform:
            from app import variant_challengers  # noqa: PLC0415

            if not hasattr(variant_challengers, "serving_transform_batch"):
                raise RuntimeError(
                    f"serving_module_not_merged:{alias}:app.variant_challengers.serving_transform_batch"
                )
            variant_challengers.require_serving_artifact(alias, metadata)
            x_raw, raw_feat_names = _resolve_raw_tabular_matrix(
                scoped,
                fixture_payload,
                alias=alias,
                expected_rows=len(symbols),
            )
            conditioner = scoped.get("conditioner")
            if conditioner is None:
                conditioner = fixture_payload.get("conditioner")
            expected_universe_symbols, min_universe_size = _resolve_expected_universe(
                scoped,
                fixture_payload,
                symbols=symbols,
            )
            x_tx, _tx_names, _tx_receipt = variant_challengers.serving_transform_batch(
                alias,
                x_raw,
                raw_feat_names,
                signal_date=dates[0],
                symbols=symbols,
                meta=metadata,
                conditioner=conditioner,
                min_universe_size=min_universe_size,
                expected_universe_symbols=expected_universe_symbols,
            )
            x_arr = np.asarray(x_tx, dtype=np.float32)
            if not bool(np.all(np.isfinite(x_arr))):
                raise ValueError(f"serving_transform_non_finite_features:{alias}")
            rg_universe_complete_verified = True
        else:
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
        tree_fmt = health.get("format", "tree")
        if needs_rg_serving_transform:
            loaded_via = (
                f"app.variant_challengers.serving_transform_batch+"
                f"app.artifact_runtime_versions.load_tree_artifact_with_health:{tree_fmt}"
            )
        else:
            loaded_via = f"app.artifact_runtime_versions.load_tree_artifact_with_health:{tree_fmt}"

    elif lower_name.endswith((".pt", ".pth")):
        import torch  # noqa: PLC0415

        device = "cuda" if (compute_tier.startswith("gpu_") and torch.cuda.is_available()) else "cpu"
        (
            raw_scores,
            feature_count_loaded,
            loaded_via,
            checkpoint_payload,
            history_sessions_loaded,
            rg_universe_complete_verified,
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
        base_family=base_family,
        rg_universe_complete_verified=rg_universe_complete_verified,
        artifact_filename=artifact_filename,
        artifact_sha256=actual_sha256,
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
    """Distinct Modal GPU function entrypoint (default L4 for formal serving)."""
    raw_gpu = str(request_item.get("gpu_type") or "L4").strip().lower().replace("-", "_")
    tier = f"gpu_{raw_gpu}" if raw_gpu else "gpu_l4"
    return _load_serving_in_modal_container(request_item, compute_tier=tier)
