"""Data-variant challengers (Wei 2026-12-06; expanded 2026-12-15 / Card #713-D4):
a formal family retrained with one data transform or a D1 transform chain, under its own alias.

Supports:
  - LightGBM_NOETF: exclude ETF rows (exclude_etf)
  - LightGBM_NOTECH: market_block:mkt16 -> feature_pool:notech38 -> daily_rank_gauss
  - LightGBM_CHIPFUND: market_block:mkt16 -> feature_pool:chipfund21 -> daily_rank_gauss
  - LightGBM_H20: label_horizon:20 -> market_block:mkt16 -> feature_pool:all131 -> daily_rank_gauss
  - MASTER_RESID3: MASTER 28ch x T20 + mkt16 gate with label_resid3 target

Training and serving agree: fold and full-fit apply the transform chain via D1 single-owner
`app.variant_transforms`, and serving mirrors the exact chain (with fail-closed full-universe RG
verification when `daily_rank_gauss` is active, and per-symbol exclusion for `exclude_etf`).
"""
from __future__ import annotations

from typing import Any, Sequence

import numpy as np

ARTIFACT_SCHEMA = "variant-challenger-artifact-v1"
FOLD_FUNCTION = "train_wf_tree_variant_challenger"
RELEASE_FUNCTION = "train_tree_variant_challenger_release"
MODERNNCA_FUNCTION = "train_modernnca_universal"
MASTER_FUNCTION = "train_master_universal"

# variant -> canonical transform spec (single key or '+'-joined D1 transform chain).
# Must stay aligned with controller active8_release_model_profiles.VARIANT_DATA_TRANSFORMS.
VARIANT_TRANSFORMS: dict[str, str] = {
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

# Families a variant can be based on (SPEC §3.4: expanded to all pooled/config families).
TREE_BASES = ("LightGBM", "ExtraTrees", "TabM", "ModernNCA", "MASTER")
_TABULAR_TREE_FAMILIES = ("LightGBM", "ExtraTrees")


def transform_steps(transform: str) -> tuple[str, ...]:
    steps = tuple(s.strip() for s in str(transform or "").split("+") if s.strip())
    if not steps:
        raise ValueError("variant_challenger_transform_empty")
    return steps


def variant_base(alias: str) -> tuple[str, str, str]:
    """(base family, variant, data transform) of a servable data variant; raises for any other name."""
    from .alpha_model_roster import R33_VARIANT_CHALLENGER_BASE
    if alias not in R33_VARIANT_CHALLENGER_BASE:
        raise ValueError(f"variant_challenger_unknown:{alias}")
    family, variant = R33_VARIANT_CHALLENGER_BASE[alias]
    if f"{family}_{variant.upper()}" != alias or family not in TREE_BASES or variant not in VARIANT_TRANSFORMS:
        raise ValueError(f"variant_challenger_alias_invalid:{alias}")
    return family, variant, VARIANT_TRANSFORMS[variant]


def is_variant(alias) -> bool:
    from .alpha_model_roster import R33_VARIANT_CHALLENGER_BASE
    return str(alias) in R33_VARIANT_CHALLENGER_BASE


def is_tree_variant(alias) -> bool:
    if not is_variant(alias):
        return False
    family, _variant, _transform = variant_base(str(alias))
    return family in _TABULAR_TREE_FAMILIES


def variant_requires_market_block(alias: str) -> str | None:
    """Return the market block arm (e.g. 'mkt16') if this variant's transform chain uses one."""
    _family, _variant, transform = variant_base(alias)
    for step in transform_steps(transform):
        if step.startswith("market_block:"):
            return step.split(":", 1)[1]
    return None


def variant_requires_stock_block(alias: str) -> str | None:
    """Return the stock block step (e.g. 'stock_block:crash_state_v1') if this variant's chain uses one."""
    _family, _variant, transform = variant_base(alias)
    for step in transform_steps(transform):
        if step.startswith("stock_block:"):
            return step
    return None


def _lifecycle_slots() -> dict[str, dict]:
    from .alpha_model_roster import R33_CHALLENGER_SLOTS
    slots = {}
    for slot, alias in R33_CHALLENGER_SLOTS.items():
        if not is_variant(alias):
            continue
        family, variant, _transform = variant_base(alias)
        if family == "MASTER":
            gate_arm = variant_requires_market_block(alias) or "mkt16"
            target_mode = "resid3" if "resid3" in variant else "5d"
            slots[slot] = {
                "modal_function": MASTER_FUNCTION,
                "payload_config": {
                    "challenger_model": family,
                    "oof_model_alias": alias,
                    "data_variant": variant,
                    "target_mode": target_mode,
                    "gate_mode": gate_arm,
                },
            }
        elif family == "ModernNCA":
            payload_cfg: dict[str, Any] = {
                "challenger_model": family,
                "oof_model_alias": alias,
                "data_variant": variant,
            }
            arm = variant_requires_market_block(alias)
            if arm:
                payload_cfg["variant_market_arm"] = arm
            slots[slot] = {
                "modal_function": MODERNNCA_FUNCTION,
                "payload_config": payload_cfg,
            }
        else:
            payload_cfg = {
                "challenger_model": family,
                "oof_model_alias": alias,
                "data_variant": variant,
            }
            arm = variant_requires_market_block(alias)
            if arm:
                payload_cfg["variant_market_arm"] = arm
            slots[slot] = {
                "modal_function": FOLD_FUNCTION,
                "payload_config": payload_cfg,
            }
    return slots


# Walk-forward slot -> Modal fold trainer and its payload (modal_app._oof_challenger_slots).
LIFECYCLE_SLOTS = _lifecycle_slots()


def identity(payload: dict, *, release: bool) -> dict[str, Any]:
    """Alias, base, transform; a fold also gets a version that never equals the fold's release version."""
    alias = str((payload or {}).get("oof_model_alias") or "")
    family, variant, transform = variant_base(alias)
    if payload.get("challenger_model") not in (None, family) or payload.get("data_transform") not in (None, transform):
        raise ValueError(f"variant_challenger_payload_mismatch:{alias}")
    ident = {
        "model": family,
        "alias": alias,
        "variant": variant,
        "data_transform": transform,
        "release": release,
    }
    if not release:
        base = str(payload.get("output_model_version") or "")
        if not base or not payload.get("oof_challenger"):
            raise ValueError("variant_challenger_oof_fold_required")
        ident["version"] = f"{base}-{alias.lower()}"
    return ident


def apply_transform(ident: dict, arrays: dict, *, ctx: dict | None = None) -> tuple[dict, dict]:
    """Apply the variant's single transform or D1 transform chain on loaded prep arrays, returning (arrays, receipt)."""
    steps = transform_steps(ident["data_transform"])
    if len(steps) == 1 and steps[0] == "exclude_etf":
        from .research_data_arms import TRANSFORMS
        arrays, receipt = TRANSFORMS["exclude_etf"](arrays, ctx=ctx or {})
        if not int(receipt.get("rows_out") or 0):
            raise ValueError(f"variant_challenger_transform_empty:{ident['alias']}")
        return arrays, receipt

    from .variant_transforms import apply_transform_chain
    rows_in = int(len(arrays["dates"]))
    out_arrays, step_receipts = apply_transform_chain(arrays, steps, ctx=ctx or {})
    rows_out = int(len(out_arrays["dates"]))
    if rows_out <= 0:
        raise ValueError(f"variant_challenger_transform_empty:{ident['alias']}")
    feature_names = list(out_arrays.get("feature_names") or (ctx or {}).get("feature_names") or [])
    receipt = {
        "transform": ident["data_transform"],
        "steps": list(steps),
        "rows_in": rows_in,
        "rows_out": rows_out,
        "rows_dropped": rows_in - rows_out,
        "feature_count": int(out_arrays["X"].shape[1]) if out_arrays.get("X") is not None else len(feature_names),
        "feature_names": feature_names,
        "step_receipts": step_receipts,
    }
    if "score_only" in out_arrays:
        so = np.asarray(out_arrays["score_only"], dtype=bool).reshape(-1)
        so_dates = sorted({str(d)[:10] for d in out_arrays["dates"][so]}) if so.any() else []
        receipt["score_only_rows"] = int(so.sum())
        receipt["score_only_dates"] = int(len(so_dates))
    return out_arrays, receipt


def fold_request_fields(payload: dict, ident: dict) -> dict:
    """The formal tree fold request (app.wf_tree_fold, as train_wf_tree_window and the research tree arm build it),
    narrowed to the base family, under the variant's own version."""
    from .wf_tree_fold import wf_tree_fold_payload, wf_tree_request_fields
    tree_payload = wf_tree_fold_payload({**payload, "output_model_version": ident["version"]},
                                        models=[ident["model"]], outer_test_evidence=True)
    fields = wf_tree_request_fields(tree_payload)
    fields.update(models_filter=[ident["model"]], generation_mode="purged_oof")
    if any(
        s.startswith("feature_pool:") or s.startswith("market_block:") or s.startswith("stock_block:")
        for s in transform_steps(ident["data_transform"])
    ):
        fields["skip_feature_pool"] = True
    return fields


def fold_result(result: dict, ident: dict) -> dict:
    """A one-model fold run as the single oof_artifact app.oof_challengers.challenger_metric reads."""
    artifacts = [row for row in ((result.get("oos_artifact") or {}).get("individual_artifacts") or [])
                 if row.get("model_name") == ident["alias"]]
    metrics = (result.get("results") or {}).get(ident["model"]) or {}
    out = {"model": ident["alias"], "variant": ident["variant"], "version": ident["version"],
           "oos_ic": metrics.get("oos_ic"), "variant_challenger": result.get("variant_challenger")}
    if result.get("error") or metrics.get("error") or len(artifacts) != 1:
        return {**out, "error": str(result.get("error") or metrics.get("error") or "challenger_oof_artifact_missing")}
    return {**out, "oof_artifact": artifacts[0]}


def release_variants(models) -> list[str]:
    """The servable data variants of a verified release contract's roster, in its (slot) order."""
    return [str(name) for name in (models or ()) if is_variant(name)]


def release_request(tree_payload: dict, alias: str, model_payload: dict) -> dict:
    """UniversalTrainRequest / trainer fields of a variant full-fit."""
    family, variant, transform = variant_base(alias)
    if family == "MASTER":
        gate_arm = variant_requires_market_block(alias) or "mkt16"
        target_mode = "resid3" if "resid3" in variant else "5d"
        request = {**tree_payload, **model_payload}
        request.update(
            oof_model_alias=alias,
            challenger_model=family,
            data_variant=variant,
            data_transform=transform,
            target_mode=target_mode,
            gate_mode=gate_arm,
        )
        for key in ("train_start", "train_end", "test_start", "test_end", "window_id"):
            request.pop(key, None)
        return request
    if family == "ModernNCA":
        arm = variant_requires_market_block(alias)
        request = {**tree_payload, **model_payload}
        request.update(
            oof_model_alias=alias,
            challenger_model=family,
            data_variant=variant,
            data_transform=transform,
        )
        if arm:
            request["variant_market_arm"] = arm
        for key in ("train_start", "train_end", "test_start", "test_end", "window_id"):
            request.pop(key, None)
        return request
    request = {**tree_payload, **model_payload}
    request.update(models_filter=[family], tree_models=[family], register_challengers=False,
                   tree_model_split=False, skip_weekly_backup=True, training_run_suffix=alias.lower(),
                   oof_model_alias=alias)
    if any(
        s.startswith("feature_pool:") or s.startswith("market_block:") or s.startswith("stock_block:")
        for s in transform_steps(transform)
    ):
        request["skip_feature_pool"] = True
    for key in ("train_start", "train_end", "test_start", "test_end", "window_id"):
        request.pop(key, None)
    return request


def release_children(aliases, *, tree_payload: dict, model_payload) -> dict:
    out: dict[str, dict] = {}
    for alias in aliases:
        family, _variant, _transform = variant_base(alias)
        if family == "MASTER":
            fn = MASTER_FUNCTION
        elif family == "ModernNCA":
            fn = MODERNNCA_FUNCTION
        else:
            fn = RELEASE_FUNCTION
        out[alias] = {"function": fn, "payload": release_request(tree_payload, alias, model_payload(alias))}
    return out


def artifact_variant_metadata(ident: dict) -> dict:
    """What the registry and serving check (controller active8_release_model_profiles._variant_metadata_blocker)."""
    receipt = ident.get("receipt") or {}
    if receipt.get("transform") != ident["data_transform"]:
        raise ValueError("variant_challenger_artifact_receipt_invalid")
    return {"schema_version": ARTIFACT_SCHEMA, "alias": ident["alias"], "base_model": ident["model"],
            "variant": ident["variant"], "data_transform": ident["data_transform"], "receipt": receipt}


def release_result(alias: str, result: dict) -> dict:
    """The one artifact registration a variant full-fit returns, keyed by its alias."""
    result = result if isinstance(result, dict) else {}
    if result.get("error"):
        return {"model": alias, "error": str(result["error"])[:2000]}
    registration = result.get("registration") if result.get("model") == alias else None
    registration = registration or (result.get("artifact_registrations") or {}).get(alias)
    if registration is None and result.get("model") == alias and result.get("artifact_path"):
        registration = {
            "artifact_path": result.get("artifact_path"),
            "metadata_path": result.get("metadata_path"),
            "checksum": result.get("checksum"),
            "metadata": result.get("metadata"),
        }
    metadata = (registration or {}).get("metadata") or {}
    if (not isinstance(registration, dict) or metadata.get("model_name") != alias
            or (metadata.get("variant_challenger") or {}).get("alias") != alias):
        return {"model": alias, "error": "variant_challenger_release_artifact_missing"}
    return {"model": alias, "registration": registration}


# --- serving -------------------------------------------------------------------------------------

def serving_exclusion(alias: str, symbol) -> str | None:
    """Why the variant has no score for this symbol (a row its transform drops in training), else None."""
    _family, _variant, transform = variant_base(alias)
    steps = transform_steps(transform)
    if "exclude_etf" in steps:
        from .research_data_arms import is_etf
        return "variant_challenger_row_excluded:etf" if bool(np.asarray(is_etf([str(symbol)])).reshape(-1)[0]) else None
    if all(
        s == "daily_rank_gauss"
        or s.startswith("feature_pool:")
        or s.startswith("market_block:")
        or s.startswith("stock_block:")
        or s.startswith("label_horizon:")
        or s == "label_resid3"
        for s in steps
    ):
        return None
    raise ValueError(f"variant_challenger_serving_transform_unknown:{transform}")


def require_serving_artifact(alias: str, meta: dict | None) -> None:
    """The loaded artifact is this variant's (its metadata block names the alias and the transform)."""
    _family, variant, transform = variant_base(alias)
    block = (meta or {}).get("variant_challenger") or {}
    if (block.get("schema_version") != ARTIFACT_SCHEMA or block.get("alias") != alias
            or block.get("variant") != variant or block.get("data_transform") != transform):
        raise ValueError("variant_challenger_serving_artifact_mismatch")
    steps = transform_steps(transform)
    stock_steps = [s for s in steps if s.startswith("stock_block:")]
    if stock_steps:
        from . import crash_state_block as csb
        step_receipts = (block.get("receipt") or {}).get("step_receipts") or []
        by_step = {
            str(item.get("step") or ""): item
            for item in step_receipts
            if isinstance(item, dict)
        }
        for s in stock_steps:
            if s != csb.STEP:
                raise ValueError(f"variant_challenger_serving_transform_unknown:{s}")
            rec = by_step.get(s)
            if not isinstance(rec, dict) or rec.get("formula") != csb.FORMULA:
                raise ValueError("variant_challenger_serving_stock_block_formula_mismatch")


def serving_transform_batch(
    alias: str,
    X_day: np.ndarray,
    feature_names: Sequence[str],
    *,
    signal_date: str,
    symbols: Sequence[str],
    meta: dict | None = None,
    conditioner: dict | None = None,
    stock_block: dict | None = None,
    min_universe_size: int | None = None,
    expected_universe_symbols: Sequence[str] | None = None,
) -> tuple[np.ndarray, list[str], dict[str, Any]]:
    """Mirror a variant's feature transform chain at serving time on a full day universe.

    Enforces fail-closed full-universe guard (`variant_rg_universe_incomplete`) whenever
    `daily_rank_gauss` is part of the chain, enforces pre-exclusion of ETFs when `exclude_etf`
    is present, enforces stock-block freshness and unmapped ceiling for `stock_block:*`,
    and verifies final columns match `meta['feature_names']`.
    """
    _family, _variant, transform = variant_base(alias)
    steps = transform_steps(transform)
    X_cur = np.asarray(X_day, dtype=np.float64)
    names_cur = [str(c) for c in feature_names]
    sym_list = [str(s) for s in symbols]
    if X_cur.ndim != 2 or X_cur.shape[0] != len(sym_list) or X_cur.shape[1] != len(names_cur):
        raise ValueError("variant_challenger_serving_shape_mismatch")

    sig_day = str(signal_date)[:10]
    dates_day = np.full(len(sym_list), sig_day, dtype="<U10")
    step_receipts: list[dict[str, Any]] = []
    unmapped_symbols: list[str] = []

    for step in steps:
        if step == "exclude_etf":
            from .research_data_arms import is_etf
            etf_mask = np.asarray(is_etf(sym_list), dtype=bool)
            if etf_mask.any():
                bad_etfs = [sym_list[i] for i in np.flatnonzero(etf_mask)[:5]]
                raise ValueError(f"variant_challenger_serving_etf_not_excluded:{','.join(bad_etfs)}")
            continue
        if step.startswith("label_horizon:") or step == "label_resid3":
            continue
        if step.startswith("market_block:"):
            if conditioner is None:
                raise ValueError(f"variant_challenger_serving_market_conditioner_missing:{alias}")
            from .market_conditioner import apply_block
            X_cur, names_cur, m_rec = apply_block(X_cur, dates_day, names_cur, conditioner)
            step_receipts.append({"step": step, **m_rec})
        elif step.startswith("stock_block:"):
            from . import crash_state_block as csb
            if step != csb.STEP:
                raise ValueError(f"variant_challenger_serving_transform_unknown:{step}")
            if stock_block is None:
                raise ValueError(f"variant_challenger_serving_stock_block_missing:{alias}")
            block_dates = stock_block.get("dates") if isinstance(stock_block, dict) else None
            if block_dates is None or len(block_dates) == 0 or str(block_dates[-1])[:10] != sig_day:
                raise ValueError(f"crash_state_signal_date_missing:{sig_day}")
            X_cur, names_cur, bad_mask, sb_rec = csb.attach(
                X_cur,
                names_cur,
                dates_day,
                sym_list,
                stock_block,
            )
            if len(bad_mask) > 0 and float(bad_mask.mean()) > csb.MAX_UNMAPPED_RATE:
                raise ValueError(f"crash_state_rows_unmapped:{int(bad_mask.sum())}/{len(bad_mask)}")
            step_unmapped = [sym_list[i] for i in np.flatnonzero(bad_mask)]
            unmapped_symbols.extend(step_unmapped)
            step_receipts.append({**sb_rec, "unmapped_symbols": step_unmapped})
        elif step.startswith("feature_pool:"):
            from .variant_transforms import select_feature_pool
            pool_name = step.split(":", 1)[1]
            X_cur, names_cur, p_rec = select_feature_pool(X_cur, names_cur, pool_name)
            step_receipts.append({"step": step, **p_rec})
        elif step == "daily_rank_gauss":
            if expected_universe_symbols is not None:
                exp_set = {str(s) for s in expected_universe_symbols}
                missing_syms = sorted(exp_set - set(sym_list))
                if missing_syms:
                    raise ValueError(
                        f"variant_rg_universe_incomplete:missing_symbols={len(missing_syms)}:{','.join(missing_syms[:5])}"
                    )
                if min_universe_size is None:
                    min_universe_size = len(exp_set)
            if min_universe_size is None or int(min_universe_size) < 1:
                raise ValueError("variant_rg_universe_incomplete:min_universe_size_required")
            from .variant_transforms import daily_rank_gauss
            X_cur, rg_rec = daily_rank_gauss(
                X_cur,
                dates_day,
                names_cur,
                min_universe_size=int(min_universe_size),
            )
            step_receipts.append({"step": step, **rg_rec})
        else:
            raise ValueError(f"variant_challenger_serving_transform_unknown:{step}")

    expected_cols = (meta or {}).get("feature_names")
    if expected_cols is not None and list(expected_cols) != list(names_cur):
        raise ValueError("variant_challenger_serving_feature_names_mismatch")
    out_receipt: dict[str, Any] = {
        "alias": alias,
        "steps": list(steps),
        "step_receipts": step_receipts,
    }
    if unmapped_symbols:
        out_receipt["unmapped_symbols"] = sorted(set(unmapped_symbols))
    return X_cur, names_cur, out_receipt


def expected_feature_names(alias: str) -> list[str]:
    """Static column list of a variant's transform chain (derived strictly from contracts, never the run receipt)."""
    from .formal_feature_contract import FEATURES131
    from .market_conditioner import arm_columns

    family, _variant, transform = variant_base(alias)
    if family == "MASTER":
        raise ValueError(f"variant_challenger_non_tabular_family:{alias}")
    if family == "ModernNCA":
        from .modernnca_training import _resolve_incumbent_transforms
        arm = variant_requires_market_block(alias)
        _, _, _, steps = _resolve_incumbent_transforms(variant_market_arm=arm)
    else:
        steps = transform_steps(transform)
    names = list(FEATURES131)
    for step in steps:
        if step == "exclude_etf" or step == "daily_rank_gauss" or step.startswith("label_horizon:") or step == "label_resid3":
            continue
        if step.startswith("market_block:"):
            add, drop = arm_columns(step.split(":", 1)[1])
            drop_set = set(drop)
            names = [n for n in names if n not in drop_set] + list(add)
        elif step.startswith("stock_block:"):
            from . import crash_state_block as csb
            if step != csb.STEP:
                raise ValueError(f"variant_challenger_expected_feature_names_step_unknown:{step}")
            names = [*names, *csb.COLUMNS]
        elif step.startswith("feature_pool:"):
            from .variant_transforms import select_feature_pool
            _x, names, _r = select_feature_pool(np.zeros((1, len(names)), dtype=np.float32), names, step.split(":", 1)[1])
        else:
            raise ValueError(f"variant_challenger_expected_feature_names_step_unknown:{step}")
    return names
