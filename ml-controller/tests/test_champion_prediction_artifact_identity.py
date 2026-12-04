"""OPS-IC-WRITER-IDENTITY: champion per-model prediction rows attest the artifact they were inferred with.

The identity comes from the frozen serving pool entry (serving_artifact_id + checksum), the same
entry Modal checks the loaded bytes against. Missing or unverifiable identity leaves the row
unattested (NULL in D1), never a substituted value.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services import recommendation_service  # noqa: E402
from services.active8_score_semantics import (  # noqa: E402
    MODEL_TARGET_SEMANTIC_VERSION,
    normalize_active8_cross_sectional_scores,
)
from services.model_ic_tracker import compute_weekly_ic_from_rows  # noqa: E402

MODELS = ("LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN")
VERSION = "v20261109102955"


def _checksum(model: str) -> str:
    return "sha256:" + (format(abs(hash(model)) % (1 << 64), "016x") * 4)


def _pool(**overrides) -> dict:
    pool = {
        model: {
            "version": VERSION,
            "serving_artifact_id": f"{model}:{VERSION}:oof_full_fit_release",
            "checksum": _checksum(model),
        }
        for model in MODELS
    }
    for model, entry in overrides.items():
        pool[model] = entry
    return pool


def _predictions() -> dict:
    return {
        symbol: {
            "stock_meta": {"market": "TWSE"},
            "rank_scores": {model: value for model in MODELS},
            "feature_version": "formal137:test",
            "signal": "HOLD",
            "ensemble_v2": {"signal": "HOLD", "signal_source": "active8_ensemble_artifact"},
        }
        for symbol, value in (("A", 0.2), ("B", 0.5), ("C", 0.8))
    }


def _normalize(pool_models) -> dict:
    predictions = _predictions()
    normalize_active8_cross_sectional_scores(
        predictions,
        artifact_versions={model: VERSION for model in MODELS},
        artifact_target_semantics={model: MODEL_TARGET_SEMANTIC_VERSION for model in MODELS},
        run_date="2026-12-01",
        pool_models=pool_models,
    )
    return predictions


def _write(monkeypatch, predictions) -> list[tuple[str, list]]:
    captured: list[tuple[str, list]] = []
    monkeypatch.setattr(recommendation_service, "_predictions_batch_execute",
                        lambda statements: captured.extend(statements) or {})
    written = recommendation_service.write_predictions_to_d1(
        predictions, {"A": 1, "B": 2, "C": 3}, "2026-12-01")
    assert written > 0
    return captured


def _rows(captured, model_name) -> list[dict]:
    return [json.loads(params[5]) for sql, params in captured
            if sql.startswith("INSERT") and len(params) == 13 and params[1] == model_name]


def _ensemble_rows(captured) -> list[dict]:
    return [json.loads(params[4]) for sql, params in captured
            if sql.startswith("INSERT") and len(params) == 12]


def test_lineage_records_serving_identity_of_scored_version():
    lineage = _normalize(_pool())["A"]["model_score_lineage"]
    for model in MODELS:
        assert lineage["artifact_versions"][model] == VERSION
        assert lineage["artifact_ids"][model] == f"{model}:{VERSION}:oof_full_fit_release"
        assert lineage["artifact_checksums"][model] == _checksum(model)


def test_writer_attests_the_inferring_artifact_on_every_champion_row(monkeypatch):
    captured = _write(monkeypatch, _normalize(_pool()))
    for model in MODELS:
        rows = _rows(captured, model)
        assert len(rows) == 3
        for row in rows:
            signal = row["model_signal"]
            assert signal["artifact_version"] == VERSION
            assert signal["artifact_id"] == f"{model}:{VERSION}:oof_full_fit_release"
            assert signal["artifact_checksum"] == _checksum(model)


def test_checksum_is_normalized_to_lowercase(monkeypatch):
    upper = _pool(GNN={"version": VERSION, "serving_artifact_id": f"GNN:{VERSION}:oof_full_fit_release",
                       "checksum": _checksum("GNN").upper().replace("SHA256:", "sha256:")})
    captured = _write(monkeypatch, _normalize(upper))
    assert {row["model_signal"]["artifact_checksum"] for row in _rows(captured, "GNN")} == {_checksum("GNN")}


def test_unverifiable_identity_leaves_row_unattested_not_substituted(monkeypatch):
    pool = _pool(
        # Pool entry for another version than the one scored: not this artifact.
        LightGBM={"version": "v20261011204631", "serving_artifact_id": "LightGBM:v20261011204631:oof_full_fit_release",
                  "checksum": _checksum("LightGBM")},
        # Missing checksum: an id alone is not written.
        XGBoost={"version": VERSION, "serving_artifact_id": f"XGBoost:{VERSION}:oof_full_fit_release"},
        # Malformed checksum.
        ExtraTrees={"version": VERSION, "serving_artifact_id": f"ExtraTrees:{VERSION}:oof_full_fit_release",
                    "checksum": "sha256:not-a-digest"},
        # Missing id.
        TabM={"version": VERSION, "checksum": _checksum("TabM")},
    )
    captured = _write(monkeypatch, _normalize(pool))
    for model in ("LightGBM", "XGBoost", "ExtraTrees", "TabM"):
        for row in _rows(captured, model):
            assert row["model_signal"]["artifact_version"] == VERSION
            assert "artifact_id" not in row["model_signal"]
            assert "artifact_checksum" not in row["model_signal"]
    for row in _rows(captured, "GNN"):
        assert row["model_signal"]["artifact_id"] == f"GNN:{VERSION}:oof_full_fit_release"


def test_no_pool_means_unattested_rows(monkeypatch):
    captured = _write(monkeypatch, _normalize(None))
    for model in MODELS:
        for row in _rows(captured, model):
            assert "artifact_id" not in row["model_signal"]
            assert "artifact_checksum" not in row["model_signal"]


def test_ensemble_row_lineage_keeps_its_prior_shape(monkeypatch):
    captured = _write(monkeypatch, _normalize(_pool()))
    for row in _ensemble_rows(captured):
        lineage = row["model_score_lineage"]
        assert lineage["artifact_versions"] == {model: VERSION for model in MODELS}
        assert "artifact_ids" not in lineage
        assert "artifact_checksums" not in lineage


def test_attested_rows_count_for_matching_champion_and_fail_for_another_artifact(monkeypatch):
    captured = _write(monkeypatch, _normalize(_pool()))
    rows = []
    for row_id, (sql, params) in enumerate(captured):
        if not (sql.startswith("INSERT") and len(params) == 13 and params[1] == "GNN"):
            continue
        rows.append({
            "id": row_id, "stock_id": params[0], "model_name": "GNN", "prediction_date": "2026-12-01",
            "generated_at": "2026-12-01 10:00:00", "direction_accuracy": params[4],
            "forecast_data": params[5], "actual_return_pct": float(params[0]), "verified_at": "2026-12-15",
            "verification_label_schema_version": MODEL_TARGET_SEMANTIC_VERSION,
        })
    expected = {"artifact_id": f"GNN:{VERSION}:oof_full_fit_release", "checksum": _checksum("GNN")}
    ok = compute_weekly_ic_from_rows(rows, min_samples=1, min_dates=1, all_tracked=("GNN",),
                                     expected_artifact_versions={"GNN": VERSION},
                                     expected_artifact_identities={"GNN": expected})["GNN"]
    assert ok["diagnostics"]["artifact_identity_mismatch_rows"] == 0
    assert ok["diagnostics"]["artifact_identity_unattested_rows"] == 0
    other = compute_weekly_ic_from_rows(rows, min_samples=1, min_dates=1, all_tracked=("GNN",),
                                        expected_artifact_versions={"GNN": VERSION},
                                        expected_artifact_identities={"GNN": {**expected, "checksum": _checksum("TabM")}})["GNN"]
    assert other["diagnostics"]["artifact_identity_mismatch_rows"] == 3
