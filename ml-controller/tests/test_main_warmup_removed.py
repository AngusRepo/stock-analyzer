"""Card #1022 Option A acceptance lock:
- Controller POST /warmup is deleted completely (no 410 stub).
- GET /health remains healthy and public to wake Cloud Run ml-controller.
- services/warmup_service.py is deleted.
"""
from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

import main as app_main


def test_post_warmup_route_is_completely_removed_without_410_stub() -> None:
    route_paths = {getattr(route, "path", None) for route in app_main.app.routes}
    assert "/warmup" not in route_paths
    assert not hasattr(app_main, "warmup")
    assert not hasattr(app_main, "_warmup_payload")

    client = TestClient(app_main.app)
    resp = client.post("/warmup")
    assert resp.status_code == 404, f"expected 404 (not 410 stub or 200), got {resp.status_code}"


def test_get_health_endpoint_wakes_controller_without_modal_warmup() -> None:
    client = TestClient(app_main.app)
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["service"] == "ml-controller"
    assert "pipelineJobConfigured" in body
    assert "verifyJobConfigured" in body
    assert "callbackConfigured" in body


def test_controller_main_and_services_have_no_modal_warmup_wiring() -> None:
    controller_root = Path(__file__).resolve().parents[1]
    main_text = (controller_root / "main.py").read_text(encoding="utf-8")
    assert "/warmup" not in main_text
    assert "warmup_service" not in main_text
    assert not (controller_root / "services" / "warmup_service.py").exists()
