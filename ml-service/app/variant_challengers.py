"""Data-variant challengers (Wei 2026-12-06): a formal family retrained with one data transform, under its own alias.

LightGBM_NOETF is LightGBM on its own fold and release payload with the ETF rows (codes starting "00",
app.research_data_arms.is_etf) excluded from training and from its test rows (C28-11 T1/NEW-53, until now the
research arm of the same name). Like a market challenger (app.market_conditioner_release) it is a roster candidate
(alpha_model_roster.R33_VARIANT_CHALLENGER_BASE): a walk-forward slot writes its fold OOF under the alias
(LIFECYCLE_SLOTS, cohort challenger_metrics), the walk-forward aggregate carries its outer-OOF promotion evidence
(market_conditioner_release.challenger_promotion_evidence), the release full-fits it when the roster selection
admits it, and serving scores it under its alias. It reads no market block, so it has no block precheck.

Training and serving agree: train_universal_from_gcs applies the transform to the loaded prep (fold and full-fit
alike), and serving never scores a row the transform would have dropped: an ETF is that model's per-name gap for
the day (z=0 like any other missing score, r33_ensemble), never a score from a model that saw no ETF.
"""
from __future__ import annotations

from typing import Any

import numpy as np

ARTIFACT_SCHEMA = "variant-challenger-artifact-v1"
FOLD_FUNCTION = "train_wf_tree_variant_challenger"
RELEASE_FUNCTION = "train_tree_variant_challenger_release"
# variant -> app.research_data_arms.TRANSFORMS key (controller active8_release_model_profiles.VARIANT_DATA_TRANSFORMS).
VARIANT_TRANSFORMS = {"noetf": "exclude_etf"}
# Families a variant can be based on: the tree families train_universal_from_gcs trains.
TREE_BASES = ("LightGBM", "ExtraTrees")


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


def _lifecycle_slots() -> dict[str, dict]:
    from .alpha_model_roster import R33_CHALLENGER_SLOTS
    slots = {}
    for slot, alias in R33_CHALLENGER_SLOTS.items():
        if is_variant(alias):
            family, variant, _transform = variant_base(alias)
            slots[slot] = {"modal_function": FOLD_FUNCTION,
                           "payload_config": {"challenger_model": family, "oof_model_alias": alias,
                                              "data_variant": variant}}
    return slots


# Walk-forward slot -> Modal fold trainer and its payload (modal_app._oof_challenger_slots).
LIFECYCLE_SLOTS = _lifecycle_slots()


def identity(payload: dict, *, release: bool) -> dict[str, Any]:
    """Alias, base, transform; a fold also gets a version that never equals the fold's release version."""
    alias = str((payload or {}).get("oof_model_alias") or "")
    family, variant, transform = variant_base(alias)
    if payload.get("challenger_model") not in (None, family) or payload.get("data_transform") not in (None, transform):
        raise ValueError(f"variant_challenger_payload_mismatch:{alias}")
    ident = {"model": family, "alias": alias, "variant": variant, "data_transform": transform, "release": release}
    if not release:
        base = str(payload.get("output_model_version") or "")
        if not base or not payload.get("oof_challenger"):
            raise ValueError("variant_challenger_oof_fold_required")
        ident["version"] = f"{base}-{alias.lower()}"
    return ident


def apply_transform(ident: dict, arrays: dict, *, ctx: dict | None = None) -> tuple[dict, dict]:
    """The variant's data transform on the loaded prep arrays (research_data_arms.ROW_KEYS), and its receipt."""
    from .research_data_arms import TRANSFORMS
    arrays, receipt = TRANSFORMS[ident["data_transform"]](arrays, ctx=ctx or {})
    if not int(receipt.get("rows_out") or 0):
        raise ValueError(f"variant_challenger_transform_empty:{ident['alias']}")
    return arrays, receipt


def fold_request_fields(payload: dict, ident: dict) -> dict:
    """The formal tree fold request (app.wf_tree_fold, as train_wf_tree_window and the research tree arm build it),
    narrowed to the base family, under the variant's own version."""
    from .wf_tree_fold import wf_tree_fold_payload, wf_tree_request_fields
    tree_payload = wf_tree_fold_payload({**payload, "output_model_version": ident["version"]},
                                        models=[ident["model"]], outer_test_evidence=True)
    fields = wf_tree_request_fields(tree_payload)
    fields.update(models_filter=[ident["model"]], generation_mode="purged_oof")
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
    """UniversalTrainRequest fields of a variant full-fit: the release tree group's payload narrowed to the base
    family, the variant profile's payload (the base family's own plus the transform) on top."""
    family, _variant, _transform = variant_base(alias)
    request = {**tree_payload, **model_payload}
    request.update(models_filter=[family], tree_models=[family], register_challengers=False,
                   tree_model_split=False, skip_weekly_backup=True, training_run_suffix=alias.lower(),
                   oof_model_alias=alias)
    for key in ("train_start", "train_end", "test_start", "test_end", "window_id"):
        request.pop(key, None)
    return request


def release_children(aliases, *, tree_payload: dict, model_payload) -> dict:
    return {alias: {"function": RELEASE_FUNCTION, "payload": release_request(tree_payload, alias, model_payload(alias))}
            for alias in aliases}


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
    metadata = (registration or {}).get("metadata") or {}
    if (not isinstance(registration, dict) or metadata.get("model_name") != alias
            or (metadata.get("variant_challenger") or {}).get("alias") != alias):
        return {"model": alias, "error": "variant_challenger_release_artifact_missing"}
    return {"model": alias, "registration": registration}


# --- serving -------------------------------------------------------------------------------------

def serving_exclusion(alias: str, symbol) -> str | None:
    """Why the variant has no score for this symbol (a row its transform drops in training), else None."""
    _family, _variant, transform = variant_base(alias)
    if transform == "exclude_etf":
        from .research_data_arms import is_etf
        return "variant_challenger_row_excluded:etf" if bool(np.asarray(is_etf([str(symbol)])).reshape(-1)[0]) else None
    raise ValueError(f"variant_challenger_serving_transform_unknown:{transform}")


def require_serving_artifact(alias: str, meta: dict | None) -> None:
    """The loaded artifact is this variant's (its metadata block names the alias and the transform)."""
    _family, variant, transform = variant_base(alias)
    block = (meta or {}).get("variant_challenger") or {}
    if (block.get("schema_version") != ARTIFACT_SCHEMA or block.get("alias") != alias
            or block.get("variant") != variant or block.get("data_transform") != transform):
        raise ValueError("variant_challenger_serving_artifact_mismatch")
