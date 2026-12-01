"""The walk-forward tree fold payload and its UniversalTrainRequest fields, in one place.

walk_forward_orchestrator builds the formal tree payload of a window with wf_tree_fold_payload and
train_wf_tree_window turns it into a request with wf_tree_request_fields. A C28-11 research tree arm
(app.research_tree) goes through the very same two functions, with its one base model, so a research
fold trains on the formal fold's request plus the arm's settings and nothing else.
"""
from __future__ import annotations

TREE_FAMILIES = ("XGBoost", "ExtraTrees", "LightGBM")


def wf_fold_gcs_prefix(cohort_id: str, window_id) -> str:
    """The formal fold's walk-forward folder (its per-window feature pool lives here)."""
    return f"walk_forward/oof_cohorts/{cohort_id}/w{window_id}"


def wf_tree_fold_payload(train_payload: dict, *, models, outer_test_evidence: bool) -> dict:
    """The fold payload (modal_app._wf_fold_train_payload) plus the tree-only settings."""
    tree_payload = dict(train_payload)
    tree_payload["feature_pool_path"] = (
        f"{wf_fold_gcs_prefix(train_payload['cohort_id'], train_payload['window_id'])}/feature_pool.json")
    fold_tree_models = [m for m in TREE_FAMILIES if m in set(models)]
    if len(fold_tree_models) != len(TREE_FAMILIES):
        tree_payload["tree_models"] = fold_tree_models
    if outer_test_evidence:
        tree_payload["fold_model_cpcv"] = "outer_test_date_panel"
    return tree_payload


def wf_tree_request_fields(payload: dict) -> dict:
    """UniversalTrainRequest fields of one walk-forward tree fold."""
    from .formal_feature_contract import payload_semantic
    gcs_prefix = str(payload.get("prep_gcs_prefix") or "universal").strip().rstrip("/")
    return dict(
        feature_semantic_version=payload_semantic(payload),
        batch_count=payload.get("batch_count", 5),
        models_filter=payload.get("tree_models") or list(TREE_FAMILIES),
        skip_feature_pool=payload.get("skip_feature_pool", False),
        feature_release_mode=payload.get("feature_release_mode"),
        train_start=payload["train_start"],
        train_end=payload["train_end"],
        test_start=payload["test_start"],
        test_end=payload["test_end"],
        gcs_prefix=gcs_prefix,
        window_id=payload["window_id"],
        skip_weekly_backup=True,
        # 2026-04-19 N2: default to the per-window pool path the orchestrator writes.
        feature_pool_path=payload.get("feature_pool_path") or f"{gcs_prefix}/feature_pool.json",
        generation_mode=str(payload.get("generation_mode") or "native"),
        cohort_id=payload.get("cohort_id"),
        fold_id=str(payload.get("fold_id") or payload.get("window_id") or ""),
        output_model_version=payload.get("output_model_version"),
        fold_model_cpcv=str(payload.get("fold_model_cpcv") or "nested_cpcv"),
    )
