"""C13 Stage 1 (board#715) contract tests: dual-extension validation across all 3 validators.

Verifies:
1. Every family (including challengers and D4 ModernNCA / MASTER / variants) x every extension
   yields the exact same accept/reject verdict and error code across:
   - ml-controller/services/model_serving_resolver.py (_artifact_structure_block_reason)
   - ml-controller/services/model_artifact_registry.py (artifact_extension_blocker)
   - ml-service/app/serving_resolver.py (_artifact_block_reason)
2. Legacy 2026-12 .joblib artifacts still pass; .pkl and .ckpt are always rejected.
3. Error code format is preserved; multi-extension models sort allowed values joined by '|'.
4. Dead _default_artifact_path helpers are removed from both resolvers.
5. Path builders (PRODUCTION_ARTIFACT_EXTENSIONS / model_artifact_path / ARTIFACT_EXTENSIONS)
   stay unchanged in Stage 1.
"""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ml-service"))
sys.path.insert(0, str(ROOT / "ml-controller"))

from app import serving_resolver as modal_resolver  # noqa: E402
from services import (  # noqa: E402
    alpha_model_roster as roster,
    model_artifact_registry as registry,
    model_serving_resolver as controller_resolver,
)
from services.evidence_contracts import LABEL_SCHEMA_VERSION  # noqa: E402
from services.model_serving_resolver import FORMAL_FEATURE_SEMANTIC_VERSION  # noqa: E402

VALID_CHECKSUM = "sha256:" + "a" * 64

EXPECTED_ALLOWED: dict[str, frozenset[str]] = {
    "LightGBM": frozenset({"joblib", "txt"}),
    "XGBoost": frozenset({"joblib"}),
    "ExtraTrees": frozenset({"joblib", "npz"}),
    "TabM": frozenset({"pt"}),
    "GNN": frozenset({"pt"}),
    "DLinear": frozenset({"pt"}),
    "TimeXer": frozenset({"pt"}),
    "PatchTST": frozenset({"zip"}),
    "iTransformer": frozenset({"zip"}),
    "ALSTM": frozenset({"pt"}),
    "ModernNCA": frozenset({"pt"}),
    "MASTER": frozenset({"pt"}),
    "TimesFM": frozenset({"json"}),
    "LightGBM_MKT0": frozenset({"joblib", "txt"}),
    "ExtraTrees_MKT0": frozenset({"joblib", "npz"}),
    "ExtraTrees_MKT9": frozenset({"joblib", "npz"}),
    "ExtraTrees_MKT16": frozenset({"joblib", "npz"}),
    "ExtraTrees_MKT18": frozenset({"joblib", "npz"}),
    "TabM_MKT9": frozenset({"pt"}),
    "LightGBM_NOETF": frozenset({"joblib", "txt"}),
    "LightGBM_NOTECH": frozenset({"joblib", "txt"}),
    "LightGBM_CHIPFUND": frozenset({"joblib", "txt"}),
    "LightGBM_H20": frozenset({"joblib", "txt"}),
    "MASTER_RESID3": frozenset({"pt"}),
}
EXPECTED_ALLOWED.update({a: EXPECTED_ALLOWED[f] for a, (f, _arm) in roster.R33_CHALLENGER_BASE.items()})

TEST_EXTENSIONS = ("joblib", "txt", "npz", "pt", "zip", "json", "pkl", "ckpt", "TXT", "NPZ", "")


def _extract_extension_error(reason: str | None) -> str | None:
    if reason and reason.startswith("artifact_extension_"):
        return reason
    return None


def _controller_resolver_ext_verdict(model_name: str, artifact_path: str) -> str | None:
    role = "l2_feature_sidecar" if model_name == "TimesFM" else "alpha"
    artifact = {
        "artifact_path": artifact_path,
        "checksum": VALID_CHECKSUM,
        "candidate_type": "probe_after_extension_check",
    }
    return _extract_extension_error(
        controller_resolver._artifact_structure_block_reason(
            artifact, model_name=model_name, artifact_role=role
        )
    )


def _registry_ext_verdict(model_name: str, artifact_path: str) -> str | None:
    blocker = registry.artifact_extension_blocker(
        {"model_name": model_name, "artifact_path": artifact_path}
    )
    return blocker["code"] if blocker else None


def _modal_resolver_ext_verdict(model_name: str, artifact_path: str) -> str | None:
    role = "l2_feature_sidecar" if model_name == "TimesFM" else "alpha"
    artifact = {
        "state": "production",
        "artifact_path": artifact_path,
        "metadata_path": f"universal/{model_name.lower()}/metadata_v1.json",
        "checksum": VALID_CHECKSUM,
        "candidate_type": "probe_after_extension_check",
    }
    return _extract_extension_error(
        modal_resolver._artifact_block_reason(
            artifact, model_name=model_name, artifact_role=role
        )
    )


def test_allowed_extension_tables_match_across_all_three_validators():
    assert controller_resolver.ALLOWED_ARTIFACT_EXTENSIONS == EXPECTED_ALLOWED
    assert registry.ALLOWED_ARTIFACT_EXTENSIONS == EXPECTED_ALLOWED
    assert modal_resolver.ALLOWED_ARTIFACT_EXTENSIONS == EXPECTED_ALLOWED
    # Every servable model (base + D4 + challengers) + TimesFM is covered.
    assert set(EXPECTED_ALLOWED) == set(roster.SERVABLE_MODELS) | {"TimesFM"}


def test_dead_default_artifact_path_removed_from_both_resolvers():
    assert not hasattr(controller_resolver, "_default_artifact_path")
    assert not hasattr(modal_resolver, "_default_artifact_path")


def test_stage1_leaves_path_builders_unchanged():
    assert registry.PRODUCTION_ARTIFACT_EXTENSIONS["LightGBM"] == "joblib"
    assert registry.PRODUCTION_ARTIFACT_EXTENSIONS["ExtraTrees"] == "joblib"
    assert registry.PRODUCTION_ARTIFACT_EXTENSIONS["LightGBM_MKT0"] == "joblib"
    assert registry.PRODUCTION_ARTIFACT_EXTENSIONS["LightGBM_NOETF"] == "joblib"
    assert registry.PRODUCTION_ARTIFACT_EXTENSIONS["ExtraTrees_MKT9"] == "joblib"
    assert registry.model_artifact_path("LightGBM", "v1") == "universal/lightgbm/v1.joblib"
    assert registry.model_artifact_path("ExtraTrees", "v1") == "universal/extratrees/v1.joblib"
    assert controller_resolver.ARTIFACT_EXTENSIONS["LightGBM"] == "joblib"
    assert controller_resolver.ARTIFACT_EXTENSIONS["ExtraTrees"] == "joblib"
    assert modal_resolver.ARTIFACT_EXTENSIONS["LightGBM"] == "joblib"
    assert modal_resolver.ARTIFACT_EXTENSIONS["ExtraTrees"] == "joblib"


@pytest.mark.parametrize("model_name", sorted(EXPECTED_ALLOWED))
@pytest.mark.parametrize("ext", TEST_EXTENSIONS)
def test_three_validators_agree_on_every_family_and_extension(model_name: str, ext: str):
    path = f"universal/{model_name.lower()}/v202701.{ext}" if ext else f"universal/{model_name.lower()}/v202701"
    allowed = EXPECTED_ALLOWED[model_name]
    normalized_ext = ext.lower()
    if normalized_ext in allowed:
        expected_code = None
    else:
        expected_label = "|".join(sorted(allowed))
        expected_code = f"artifact_extension_{normalized_ext or 'missing'}_expected_{expected_label}"

    v_ctrl = _controller_resolver_ext_verdict(model_name, path)
    v_reg = _registry_ext_verdict(model_name, path)
    v_modal = _modal_resolver_ext_verdict(model_name, path)

    assert v_ctrl == expected_code
    assert v_reg == expected_code
    assert v_modal == expected_code


def test_registry_next_action_lists_all_sorted_extensions():
    blocker_lgb = registry.artifact_extension_blocker(
        {"model_name": "LightGBM", "artifact_path": "universal/lightgbm/v1.pkl"}
    )
    assert blocker_lgb is not None
    assert blocker_lgb["code"] == "artifact_extension_pkl_expected_joblib|txt"
    assert ".joblib or .txt" in blocker_lgb["next_action"]

    blocker_et = registry.artifact_extension_blocker(
        {"model_name": "ExtraTrees_MKT9", "artifact_path": "universal/extratrees_mkt9/v1.ckpt"}
    )
    assert blocker_et is not None
    assert blocker_et["code"] == "artifact_extension_ckpt_expected_joblib|npz"
    assert ".joblib or .npz" in blocker_et["next_action"]

    blocker_single = registry.artifact_extension_blocker(
        {"model_name": "ModernNCA", "artifact_path": "universal/modernnca/v1.joblib"}
    )
    assert blocker_single is not None
    assert blocker_single["code"] == "artifact_extension_joblib_expected_pt"
    assert "ending in .pt," in blocker_single["next_action"]


@pytest.mark.parametrize(
    ("model_name", "ext"),
    [
        ("LightGBM", "joblib"),
        ("LightGBM", "txt"),
        ("ExtraTrees", "joblib"),
        ("ExtraTrees", "npz"),
    ],
)
def test_full_structure_checks_pass_for_tree_legacy_and_no_pickle_formats(model_name: str, ext: str):
    meta = {
        "model_name": model_name,
        "target_semantic_version": LABEL_SCHEMA_VERSION,
        "feature_semantic_version": FORMAL_FEATURE_SEMANTIC_VERSION,
    }
    artifact = {
        "state": "production",
        "artifact_path": f"universal/{model_name.lower()}/v202701.{ext}",
        "metadata_path": f"universal/{model_name.lower()}/metadata_v202701.json",
        "checksum": VALID_CHECKSUM,
        "candidate_type": "oof_full_fit_release",
        "metadata": meta,
    }
    assert controller_resolver._artifact_structure_block_reason(
        artifact, model_name=model_name, artifact_role="alpha"
    ) is None
    assert modal_resolver._artifact_block_reason(
        artifact, model_name=model_name, artifact_role="alpha"
    ) is None
    assert registry.artifact_extension_blocker(
        {"model_name": model_name, "artifact_path": artifact["artifact_path"]}
    ) is None


@pytest.mark.parametrize(
    ("alias", "family", "arm", "ext"),
    [
        ("LightGBM_MKT0", "LightGBM", "mkt0", "joblib"),
        ("LightGBM_MKT0", "LightGBM", "mkt0", "txt"),
        ("ExtraTrees_MKT9", "ExtraTrees", "mkt9", "joblib"),
        ("ExtraTrees_MKT9", "ExtraTrees", "mkt9", "npz"),
    ],
)
def test_full_structure_checks_pass_for_tree_challengers_both_extensions(
    alias: str, family: str, arm: str, ext: str
):
    from services.active8_release_model_profiles import MARKET_CONDITIONER_ARM_FEATURE_COUNTS

    names = [f"f{i}" for i in range(MARKET_CONDITIONER_ARM_FEATURE_COUNTS[arm])]
    digest = hashlib.sha256(json.dumps(names, separators=(",", ":")).encode()).hexdigest()
    meta = {
        "model_name": alias,
        "target_semantic_version": LABEL_SCHEMA_VERSION,
        "feature_semantic_version": FORMAL_FEATURE_SEMANTIC_VERSION,
        "feature_names": names,
        "market_conditioner": {
            "schema_version": "market-conditioner-artifact-v1",
            "alias": alias,
            "base_model": family,
            "arm": arm,
            "feature_names": names,
            "receipt": {"arm": arm, "feature_names_sha256": digest},
        },
    }
    artifact = {
        "state": "production",
        "artifact_path": f"universal/{alias.lower()}/v202701.{ext}",
        "metadata_path": f"universal/{alias.lower()}/metadata_v202701.json",
        "checksum": VALID_CHECKSUM,
        "candidate_type": "oof_full_fit_release",
        "metadata": meta,
    }
    assert controller_resolver._artifact_structure_block_reason(
        artifact, model_name=alias, artifact_role="alpha"
    ) is None
    assert modal_resolver._artifact_block_reason(
        artifact, model_name=alias, artifact_role="alpha"
    ) is None
    assert registry.artifact_extension_blocker(
        {"model_name": alias, "artifact_path": artifact["artifact_path"]}
    ) is None
