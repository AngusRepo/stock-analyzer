from __future__ import annotations

import asyncio
import importlib.util
from pathlib import Path

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from starlette.requests import Request

ML_CONTROLLER_DIR = Path(__file__).resolve().parents[1]
MAIN_PATH = ML_CONTROLLER_DIR / "main.py"


def _load_fresh_main(monkeypatch, *, env: dict[str, str | None], name: str):
    managed_keys = (
        "ENVIRONMENT",
        "K_SERVICE",
        "CLOUD_RUN_JOB",
        "ML_CONTROLLER_SECRET",
        "STOCKVISION_SOURCE_SHA",
    )
    for key in managed_keys:
        monkeypatch.delenv(key, raising=False)
    for key, value in env.items():
        if value is not None:
            monkeypatch.setenv(key, value)

    spec = importlib.util.spec_from_file_location(name, MAIN_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    "env_case",
    [
        {"ENVIRONMENT": "production"},
        {"ENVIRONMENT": "development", "K_SERVICE": "ml-controller"},
        {"ENVIRONMENT": "development", "CLOUD_RUN_JOB": "pipeline-job"},
        {"ENVIRONMENT": "PRODUCTION", "K_SERVICE": "ml-controller"},
    ],
)
def test_cloud_or_production_disables_public_docs_and_keeps_health(monkeypatch, env_case: dict[str, str]) -> None:
    mod = _load_fresh_main(
        monkeypatch,
        env={**env_case, "ML_CONTROLLER_SECRET": "unit-secret", "STOCKVISION_SOURCE_SHA": "abc1234"},
        name=f"controller_main_hardened_{abs(hash(tuple(sorted(env_case.items()))))}",
    )
    assert mod.app.docs_url is None
    assert mod.app.redoc_url is None
    assert mod.app.openapi_url is None

    client = TestClient(mod.app)
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert client.get(path).status_code == 404, f"{path} must return 404 in {env_case}"

    health = client.get("/health")
    assert health.status_code == 200
    body = health.json()
    assert body["status"] == "ok"
    assert body["provenance"]["sourceSha"] == "abc1234"


def test_local_dev_keeps_docs_enabled(monkeypatch) -> None:
    mod = _load_fresh_main(
        monkeypatch,
        env={"ENVIRONMENT": "development", "ML_CONTROLLER_SECRET": "unit-secret"},
        name="controller_main_local_dev",
    )
    assert mod.app.docs_url == "/docs"
    assert mod.app.redoc_url == "/redoc"
    assert mod.app.openapi_url == "/openapi.json"

    client = TestClient(mod.app)
    assert client.get("/openapi.json").status_code == 200
    assert client.get("/docs").status_code == 200
    assert client.get("/redoc").status_code == 200


def test_verify_token_handles_non_ascii_token_as_401_not_500(monkeypatch) -> None:
    mod = _load_fresh_main(
        monkeypatch,
        env={"ENVIRONMENT": "production", "ML_CONTROLLER_SECRET": "ascii-secret-123"},
        name="controller_main_non_ascii_auth",
    )

    # Direct ASGI request carrying non-ASCII UTF-8 bytes in X-Controller-Token
    # (latin-1 header decoding in Starlette yields non-ASCII str characters).
    scope = {
        "type": "http",
        "method": "POST",
        "path": "/finlab/backfill/d1/query",
        "headers": [(b"x-controller-token", "秘鑰-invalid-🚀".encode("utf-8"))],
    }
    req = Request(scope)
    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(mod.verify_token(req))
    assert exc_info.value.status_code == 401
    assert exc_info.value.detail == "Invalid controller token"

    # Matching secret succeeds cleanly
    ok_scope = {
        "type": "http",
        "method": "POST",
        "path": "/finlab/backfill/d1/query",
        "headers": [(b"x-controller-token", b"ascii-secret-123")],
    }
    asyncio.run(mod.verify_token(Request(ok_scope)))

    # Missing configured secret in production fails closed with 500
    mod_no_secret = _load_fresh_main(
        monkeypatch,
        env={"ENVIRONMENT": "production", "ML_CONTROLLER_SECRET": ""},
        name="controller_main_no_secret_prod",
    )
    with pytest.raises(HTTPException) as exc_500:
        asyncio.run(mod_no_secret.verify_token(Request(ok_scope)))
    assert exc_500.value.status_code == 500
