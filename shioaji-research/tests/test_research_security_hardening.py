from __future__ import annotations

import asyncio
import importlib.util
import json
from pathlib import Path

import pytest
from fastapi import HTTPException
from fastapi.routing import APIRoute


class _AsgiResponse:
    def __init__(self, status_code: int, body: bytes) -> None:
        self.status_code = status_code
        self.content = body
        self.text = body.decode("utf-8", errors="replace")

    def json(self):
        return json.loads(self.content.decode("utf-8"))


def _asgi_request(
    app,
    method: str,
    path: str,
    *,
    headers: list[tuple[bytes, bytes]] | dict[str, str] | None = None,
    json_body: dict | None = None,
) -> _AsgiResponse:
    """Invoke the real FastAPI ASGI app without requiring httpx/httpx2 (not in shioaji-research/requirements.txt)."""
    raw_path, _, query = path.partition("?")
    body = json.dumps(json_body).encode("utf-8") if json_body is not None else b""
    raw_headers: list[tuple[bytes, bytes]] = []
    if isinstance(headers, dict):
        raw_headers = [(k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in headers.items()]
    elif headers:
        raw_headers = [(k.lower(), v) for k, v in headers]
    if json_body is not None:
        raw_headers.append((b"content-type", b"application/json"))
        raw_headers.append((b"content-length", str(len(body)).encode("ascii")))
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method.upper(),
        "scheme": "http",
        "path": raw_path,
        "raw_path": raw_path.encode("ascii"),
        "query_string": query.encode("ascii"),
        "root_path": "",
        "headers": raw_headers,
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    sent = False
    status = 500
    chunks: list[bytes] = []

    async def receive():
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message):
        nonlocal status
        if message["type"] == "http.response.start":
            status = message["status"]
        elif message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))

    asyncio.run(app(scope, receive, send))
    return _AsgiResponse(status, b"".join(chunks))


MODULE_PATH = Path(__file__).resolve().parents[1] / "main.py"
_DOCS_PATHS = {"/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect"}


def _iter_api_routes(routes):
    for route in routes:
        if isinstance(route, APIRoute):
            yield route
        else:
            orig_router = getattr(route, "original_router", None)
            if orig_router is not None:
                yield from _iter_api_routes(orig_router.routes)
            elif hasattr(route, "routes"):
                yield from _iter_api_routes(route.routes)


def _dependant_calls(dependant) -> set:
    calls = set()
    for dep in getattr(dependant, "dependencies", ()) or ():
        if dep.call is not None:
            calls.add(dep.call)
        calls.update(_dependant_calls(dep))
    return calls


def _load_research(monkeypatch: pytest.MonkeyPatch, name: str, **env_overrides: str | None):
    for key in ("ENVIRONMENT", "K_SERVICE", "K_REVISION", "CLOUD_RUN_JOB", "PROXY_SERVICE_TOKEN"):
        monkeypatch.delenv(key, raising=False)
    for key, val in env_overrides.items():
        if val is not None:
            monkeypatch.setenv(key, val)
    spec = importlib.util.spec_from_file_location(name, MODULE_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    "env_vars",
    [
        {"ENVIRONMENT": "production"},
        {"ENVIRONMENT": "development", "K_SERVICE": "shioaji-research"},
        {"ENVIRONMENT": "development", "K_REVISION": "shioaji-research-00001-abc"},
        {"ENVIRONMENT": "development", "CLOUD_RUN_JOB": "test-job"},
    ],
)
def test_docs_openapi_disabled_in_production_and_cloud_runtime(
    monkeypatch: pytest.MonkeyPatch, env_vars: dict[str, str]
) -> None:
    research = _load_research(monkeypatch, "shioaji_research_docs_off", **env_vars)
    assert research.app.docs_url is None
    assert research.app.redoc_url is None
    assert research.app.openapi_url is None

    for path in ("/docs", "/redoc", "/openapi.json"):
        resp = _asgi_request(research.app, "GET", path)
        assert resp.status_code == 404, (env_vars, path, resp.status_code)


def test_docs_openapi_enabled_in_local_development(monkeypatch: pytest.MonkeyPatch) -> None:
    research = _load_research(monkeypatch, "shioaji_research_docs_dev", ENVIRONMENT="development")
    assert research.app.docs_url == "/docs"
    assert research.app.redoc_url == "/redoc"
    assert research.app.openapi_url == "/openapi.json"


def test_non_ascii_bearer_returns_401_not_500(monkeypatch: pytest.MonkeyPatch) -> None:
    research = _load_research(
        monkeypatch,
        "shioaji_research_non_ascii",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN="unit-research-token",
    )

    for bad_header in ("Bearer 中文權杖🚀", "Bearer café-token", "Bearer \u00e9"):
        with pytest.raises(HTTPException) as exc_info:
            research.verify_token(bad_header)
        assert exc_info.value.status_code == 401

    resp = _asgi_request(
        research.app,
        "GET",
        "/usage",
        headers=[(b"authorization", "Bearer 中文權杖🚀".encode("utf-8"))],
    )
    assert resp.status_code == 401


def test_health_hardening_anonymous_skips_usage_and_authenticated_returns_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    research = _load_research(
        monkeypatch,
        "shioaji_research_health",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN="unit-research-token",
    )
    research.connected = True
    usage_calls: list[bool] = []

    def fake_usage(*, force: bool = False):
        usage_calls.append(force)
        return {
            "connections": 1,
            "bytes": 1024,
            "limit_bytes": 500_000_000,
            "remaining_bytes": 499_998_976,
        }

    monkeypatch.setattr(research, "_usage_status", fake_usage)

    # Anonymous and invalid/non-ASCII Bearer /health MUST NOT call _usage_status().
    for headers in (
        {},
        {"Authorization": "Bearer wrong"},
        [(b"authorization", "Bearer 中文權杖🚀".encode("utf-8"))],
    ):
        resp = _asgi_request(research.app, "GET", "/health", headers=headers)
        assert resp.status_code == 200
        body = resp.json()
        assert body == {"status": "ok", "service": "shioaji-research", "connected": True}
        assert "usage" not in body
        assert "reconnect_failures" not in body
    assert usage_calls == []

    # Direct non-ASCII call also returns minimal payload cleanly without calling _usage_status().
    assert research.health(authorization="Bearer 中文權杖🚀") == {
        "status": "ok",
        "service": "shioaji-research",
        "connected": True,
    }
    assert usage_calls == []

    # Valid Bearer returns full diagnostic payload and invokes _usage_status().
    auth_resp = _asgi_request(research.app, "GET", "/health", headers={"Authorization": "Bearer unit-research-token"})
    assert auth_resp.status_code == 200
    auth_body = auth_resp.json()
    assert auth_body["status"] == "ok"
    assert auth_body["service"] == "shioaji-research"
    assert auth_body["owner"] == "historical_market_research"
    assert auth_body["market_data_available"] is True
    assert auth_body["usage"]["connections"] == 1
    assert "reconnect_failures" in auth_body
    assert len(usage_calls) == 1

    # Misconfigured production (empty token) fails closed without calling _usage_status().
    research_no_tok = _load_research(monkeypatch, "shioaji_research_health_notok", ENVIRONMENT="production")
    research_no_tok.connected = False
    monkeypatch.setattr(
        research_no_tok,
        "_usage_status",
        lambda **_k: (_ for _ in ()).throw(AssertionError("unauthenticated prod /health must not call _usage_status")),
    )
    no_tok_resp = _asgi_request(research_no_tok.app, "GET", "/health")
    assert no_tok_resp.status_code == 200
    assert no_tok_resp.json() == {"status": "disconnected", "service": "shioaji-research", "connected": False}


def test_health_provenance_exposed_only_when_authenticated(monkeypatch: pytest.MonkeyPatch) -> None:
    sha = "b" * 40
    research = _load_research(
        monkeypatch,
        "shioaji_research_health_prov",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN="unit-research-token",
        STOCKVISION_SOURCE_SHA=sha,
    )
    research.connected = True
    monkeypatch.setattr(research, "_usage_status", lambda **_k: {"connections": 1})

    anon = _asgi_request(research.app, "GET", "/health")
    assert anon.status_code == 200
    assert "provenance" not in anon.json()
    assert sha not in anon.text

    authed = _asgi_request(research.app, "GET", "/health", headers={"Authorization": "Bearer unit-research-token"})
    assert authed.status_code == 200
    assert authed.json()["provenance"] == {"sourceSha": sha, "schema": "v1"}

    monkeypatch.delenv("STOCKVISION_SOURCE_SHA", raising=False)
    authed_empty = _asgi_request(
        research.app, "GET", "/health", headers={"Authorization": "Bearer unit-research-token"}
    )
    assert authed_empty.status_code == 200
    assert authed_empty.json()["provenance"] == {"sourceSha": "", "schema": "v1"}


def test_structural_router_auth_guard_covers_every_route_except_health(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    research = _load_research(
        monkeypatch,
        "shioaji_research_router_guard",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN="unit-research-token",
    )

    api_routes = [
        route for route in _iter_api_routes(research.app.routes)
        if route.path not in _DOCS_PATHS
    ]
    direct_unprotected = [
        route.path
        for route in research.app.routes
        if isinstance(route, APIRoute)
        and route.path not in _DOCS_PATHS
        and research.require_service_token not in _dependant_calls(route.dependant)
    ]
    assert direct_unprotected == ["/health"]

    protected_routes = [route for route in api_routes if route.path != "/health"]
    assert len(protected_routes) == 4
    assert {route.path for route in protected_routes} == {
        "/usage",
        "/kbars/{symbol}",
        "/atr-warmup/{symbol}",
        "/kbars/batch",
    }

    for route in protected_routes:
        dep_calls = _dependant_calls(route.dependant)
        assert research.require_service_token in dep_calls, (
            f"route {route.path} missing router-level require_service_token dependency"
        )

    sample_requests = [
        ("GET", "/usage", None),
        ("GET", "/kbars/2330?start=2026-12-01&end=2026-12-02", None),
        ("GET", "/atr-warmup/2330?date=2026-12-01", None),
        ("POST", "/kbars/batch", {"symbols": ["2330"], "start": "2026-12-01", "end": "2026-12-02"}),
    ]
    for method, path, payload in sample_requests:
        resp = _asgi_request(research.app, method, path, json_body=payload)
        assert resp.status_code == 401, (method, path, resp.status_code, resp.text)
        resp_bad = _asgi_request(research.app, method, path, json_body=payload, headers={"Authorization": "Bearer wrong"})
        assert resp_bad.status_code == 401, (method, path, resp_bad.status_code)
