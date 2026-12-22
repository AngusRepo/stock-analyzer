"""Board#842 (AP-7a, Wei 2026-12-05 #8): legacy nightly auto_promote endpoint is design-disabled."""
from __future__ import annotations

import asyncio
import pytest
from fastapi import HTTPException

from routers import model_pool


def test_auto_promote_confirm_true_returns_409_without_touching_d1_or_alerts(monkeypatch):
    def forbidden(*_args, **_kwargs):
        raise AssertionError("design-disabled auto_promote must not read/write D1 or send alerts")

    monkeypatch.setattr(model_pool, "list_artifact_registry", forbidden)
    monkeypatch.setattr(model_pool, "list_champion_pointers", forbidden)
    monkeypatch.setattr(model_pool, "run_promotion_controller", forbidden)
    monkeypatch.setattr(model_pool, "run_active8_ensemble_bundle_promotion_controller", forbidden)
    monkeypatch.setattr(model_pool.discord_alert, "alert_lifecycle", forbidden)

    with pytest.raises(HTTPException) as exc:
        asyncio.run(model_pool.artifact_registry_auto_promote(model_pool.AutoPromotionRequest(confirm=True)))

    assert exc.value.status_code == 409
    assert exc.value.detail == "artifact_auto_promotion_design_disabled"


def test_auto_promote_confirm_false_keeps_400_dry_run_redirect():
    with pytest.raises(HTTPException) as exc:
        asyncio.run(model_pool.artifact_registry_auto_promote(model_pool.AutoPromotionRequest(confirm=False)))

    assert exc.value.status_code == 400
    assert "confirm=true" in str(exc.value.detail)


def test_promotion_queue_read_only_endpoint_remains_available(monkeypatch):
    monkeypatch.setattr(model_pool, "list_champion_pointers", lambda model_name=None: [
        {"model_name": "LightGBM", "champion_version": "v1"},
    ])
    monkeypatch.setattr(model_pool, "list_workbench_artifacts", lambda pointers, model_name=None, limit=200: [])
    observed = {}

    def fake_queue(rows, **kwargs):
        observed["rows"] = rows
        observed["kwargs"] = kwargs
        return {"status": "ok", "queue": [], "eligible_count": 0}

    monkeypatch.setattr(model_pool, "build_promotion_queue", fake_queue)

    res = asyncio.run(model_pool.artifact_registry_promotion_queue(model_name="LightGBM", limit=50))
    assert res == {"status": "ok", "queue": [], "eligible_count": 0}
    assert observed["kwargs"]["champion_versions"] == {"LightGBM": "v1"}
    assert observed["kwargs"]["model_validation_publication"] is True


def test_promotion_controller_dry_run_endpoint_remains_available(monkeypatch):
    monkeypatch.setattr(model_pool, "list_artifact_registry", lambda limit=500: [])
    monkeypatch.setattr(model_pool, "list_champion_pointers", lambda: [])
    called = {}

    def fake_controller(**kwargs):
        called.update(kwargs)
        return {"status": "ok", "can_promote": False, "decision": "dry_run_only"}

    monkeypatch.setattr(model_pool, "run_promotion_controller", fake_controller)

    res = asyncio.run(
        model_pool.artifact_registry_promotion_controller(
            model_pool.PromotionControllerRequest(artifact_id="art-dry-1", confirm=False, reason="dry_run_check"),
        )
    )
    assert res["status"] == "ok"
    assert res["decision"] == "dry_run_only"
    assert called["artifact_id"] == "art-dry-1"
    assert called["confirm"] is False
