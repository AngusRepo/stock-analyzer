"""One research tree arm, one fold (C28-11 data side: LightGBM / ExtraTrees base).

modal_app.train_research_arm_cpu -> _research_arm_fold -> train_research_tree_fold(payload). The payload is
app.research_arms.arm_payload: the formal fold payload, the family payload, the arm's config and its spec.
The fold payload and request come from app.wf_tree_fold, the same two functions the formal
train_wf_tree_window uses, with the arm's one base model as the tree subset, so the arm trains on the
formal fold's request plus its own version, models_filter and spec. train_universal_from_gcs applies the
arm's data transform and writes every artifact under research_ab/<cohort>/ with the alias.
"""
from __future__ import annotations

from typing import Any, Callable

from . import research_arms
from .wf_tree_fold import wf_tree_fold_payload, wf_tree_request_fields

TREE_BASES = ("LightGBM", "ExtraTrees")


def research_tree_request_fields(payload: dict) -> dict:
    """The UniversalTrainRequest fields of a research tree fold."""
    spec = research_arms.spec_of(payload)
    if spec is None or spec["base_model"] not in TREE_BASES:
        raise ValueError("research_tree_arm_spec_invalid")
    # Research arms are spawned for R33 cohorts only (modal_app._spawn_research_arms), whose tree folds
    # use the outer-test evidence (modal_app._r33_outer_test_fold_evidence).
    tree_payload = wf_tree_fold_payload(payload, models=[spec["base_model"]], outer_test_evidence=True)
    return wf_tree_request_fields(tree_payload)


def research_tree_result(result: dict, spec: dict) -> dict:
    """The one-model run as the result app.research_ab_runner.result_receipt_fields reads: an OOF artifact
    under the research prefix named for the alias, else an error."""
    base, alias = spec["base_model"], spec["alias"]
    metrics = (result.get("results") or {}).get(base) or {}
    artifacts = [row for row in ((result.get("oos_artifact") or {}).get("individual_artifacts") or [])
                 if row.get("model_name") == alias]
    out = {"model": alias, "base_model": base, "version": result.get("candidate_version"),
           "oos_ic": metrics.get("oos_ic"), "elapsed_s": result.get("elapsed_s"),
           "metadata": {"runtime_packages": research_arms.runtime_packages()}}
    if result.get("error") or metrics.get("error") or len(artifacts) != 1:
        return {**out, "error": str(result.get("error") or metrics.get("error") or "research_oof_artifact_missing")}
    artifact = artifacts[0]
    if not str(artifact.get("path") or "").startswith(spec["output_prefix"] + "/"):
        return {**out, "error": f"oof_artifact_outside_research_prefix:{artifact.get('path')}"}
    research = (artifact.get("split_metadata") or {}).get("research_arm") or {}
    return {**out, "oof_artifact": {"path": artifact["path"], "payload_checksum": artifact.get("payload_checksum"),
                                    "model_name": alias, "rows": artifact.get("rows")},
            "data_transform": research.get("data_transform")}


def train_research_tree_fold(payload: dict, *, train: Callable[..., dict] | None = None) -> dict[str, Any]:
    from .universal_training import UniversalTrainRequest
    if train is None:
        from .universal_training import train_universal_from_gcs as train
    spec = research_arms.spec_of(payload)
    req = UniversalTrainRequest(**research_tree_request_fields(payload))
    return research_tree_result(train(req, research_arm=spec), spec)
