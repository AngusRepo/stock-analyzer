"""C13 Stage 1 (board#715) tests for ml-service/app/serving_resolver.py allowed extensions."""
from __future__ import annotations

import pytest

from app import serving_resolver as resolver

VALID_CHECKSUM = "sha256:" + "b" * 64


@pytest.mark.parametrize(
    ("model_name", "allowed"),
    [
        ("LightGBM", frozenset({"joblib", "txt"})),
        ("LightGBM_MKT0", frozenset({"joblib", "txt"})),
        ("LightGBM_NOETF", frozenset({"joblib", "txt"})),
        ("LightGBM_NOTECH", frozenset({"joblib", "txt"})),
        ("LightGBM_CHIPFUND", frozenset({"joblib", "txt"})),
        ("LightGBM_H20", frozenset({"joblib", "txt"})),
        ("ExtraTrees", frozenset({"joblib", "npz"})),
        ("ExtraTrees_MKT0", frozenset({"joblib", "npz"})),
        ("ExtraTrees_MKT9", frozenset({"joblib", "npz"})),
        ("ExtraTrees_MKT16", frozenset({"joblib", "npz"})),
        ("ExtraTrees_MKT18", frozenset({"joblib", "npz"})),
        ("XGBoost", frozenset({"joblib"})),
        ("PatchTST", frozenset({"zip"})),
        ("iTransformer", frozenset({"zip"})),
        ("ModernNCA", frozenset({"pt"})),
        ("MASTER", frozenset({"pt"})),
        ("MASTER_RESID3", frozenset({"pt"})),
    ],
)
def test_serving_resolver_accepts_allowed_and_rejects_disallowed_extensions(
    model_name: str, allowed: frozenset[str]
):
    assert resolver.ALLOWED_ARTIFACT_EXTENSIONS[model_name] == allowed
    assert not hasattr(resolver, "_default_artifact_path")

    for ext in sorted(allowed):
        reason = resolver._artifact_block_reason(
            {
                "state": "production",
                "artifact_path": f"universal/{model_name.lower()}/v1.{ext}",
                "metadata_path": f"universal/{model_name.lower()}/metadata_v1.json",
                "checksum": VALID_CHECKSUM,
                "candidate_type": "probe_after_extension_check",
            },
            model_name=model_name,
            artifact_role="alpha",
        )
        assert not (reason or "").startswith("artifact_extension_")

    expected_label = "|".join(sorted(allowed))
    for bad_ext in ("pkl", "ckpt"):
        reason = resolver._artifact_block_reason(
            {
                "state": "production",
                "artifact_path": f"universal/{model_name.lower()}/v1.{bad_ext}",
                "metadata_path": f"universal/{model_name.lower()}/metadata_v1.json",
                "checksum": VALID_CHECKSUM,
                "candidate_type": "probe_after_extension_check",
            },
            model_name=model_name,
            artifact_role="alpha",
        )
        assert reason == f"artifact_extension_{bad_ext}_expected_{expected_label}"
