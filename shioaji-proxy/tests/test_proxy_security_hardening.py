from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
from fastapi import HTTPException
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient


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


def _load_proxy(monkeypatch: pytest.MonkeyPatch, name: str, **env_overrides: str | None):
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
        {"ENVIRONMENT": "development", "K_SERVICE": "shioaji-proxy"},
        {"ENVIRONMENT": "development", "K_REVISION": "shioaji-proxy-00001-abc"},
        {"ENVIRONMENT": "development", "CLOUD_RUN_JOB": "test-job"},
    ],
)
def test_docs_openapi_disabled_in_production_and_cloud_runtime(
    monkeypatch: pytest.MonkeyPatch, env_vars: dict[str, str]
) -> None:
    proxy = _load_proxy(monkeypatch, "shioaji_proxy_docs_off", **env_vars)
    assert proxy.app.docs_url is None
    assert proxy.app.redoc_url is None
    assert proxy.app.openapi_url is None

    client = TestClient(proxy.app, raise_server_exceptions=False)
    for path in ("/docs", "/redoc", "/openapi.json"):
        resp = client.get(path)
        assert resp.status_code == 404, (env_vars, path, resp.status_code)


def test_docs_openapi_enabled_in_local_development(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy(monkeypatch, "shioaji_proxy_docs_dev", ENVIRONMENT="development")
    assert proxy.app.docs_url == "/docs"
    assert proxy.app.redoc_url == "/redoc"
    assert proxy.app.openapi_url == "/openapi.json"


def test_non_ascii_bearer_returns_401_not_500(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy(
        monkeypatch,
        "shioaji_proxy_non_ascii",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN="unit-proxy-token",
    )

    for bad_header in ("Bearer 中文權杖🚀", "Bearer café-token", "Bearer \u00e9"):
        with pytest.raises(HTTPException) as exc_info:
            proxy.verify_token(bad_header)
        assert exc_info.value.status_code == 401

    import httpx

    client = TestClient(proxy.app, raise_server_exceptions=False)
    resp = client.get(
        "/market-risk",
        headers=httpx.Headers([(b"authorization", "Bearer 中文權杖🚀".encode("utf-8"))]),
    )
    assert resp.status_code == 401


def test_health_hardening_anonymous_vs_authenticated(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy(
        monkeypatch,
        "shioaji_proxy_health",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN="unit-proxy-token",
    )
    proxy.connected = True
    proxy._quote_session_up = True
    proxy._process_poisoned = False
    proxy.watched_orderbook_symbols["0050"] = proxy.time.time() + 3600

    # Anonymous /health must not even touch orderbook_health_summary() or leak symbol names.
    monkeypatch.setattr(
        proxy,
        "orderbook_health_summary",
        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("anonymous /health must not compute orderbook summary")),
    )
    import httpx

    client = TestClient(proxy.app, raise_server_exceptions=False)

    for headers in (
        {},
        {"Authorization": "Bearer wrong"},
        httpx.Headers([(b"authorization", "Bearer 中文權杖🚀".encode("utf-8"))]),
    ):
        resp = client.get("/health", headers=headers)
        assert resp.status_code == 200
        body = resp.json()
        assert body == {"status": "ok", "service": "shioaji-proxy", "ok": True}
        assert "orderbook_watch" not in body
        assert "samples" not in resp.text
        assert "0050" not in resp.text

    # Direct non-ASCII call also returns minimal payload cleanly (never 500).
    assert proxy.health(authorization="Bearer 中文權杖🚀") == {
        "status": "ok",
        "service": "shioaji-proxy",
        "ok": True,
    }

    # Authenticated /health returns full diagnostic payload (Worker cron res.ok contract intact).
    monkeypatch.undo()
    proxy = _load_proxy(
        monkeypatch,
        "shioaji_proxy_health_auth",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN="unit-proxy-token",
    )
    proxy.connected = True
    proxy._quote_session_up = True
    proxy._process_poisoned = False
    proxy.watched_orderbook_symbols["0050"] = proxy.time.time() + 3600
    client = TestClient(proxy.app, raise_server_exceptions=False)
    auth_resp = client.get("/health", headers={"Authorization": "Bearer unit-proxy-token"})
    assert auth_resp.status_code == 200
    auth_body = auth_resp.json()
    assert auth_body["status"] == "ok"
    assert auth_body["service"] == "shioaji-proxy"
    assert auth_body["ok"] is True
    assert "orderbook_watch" in auth_body
    assert "orderbook_recovery" in auth_body
    assert "subscription_healthy" in auth_body

    # Misconfigured production (empty token) fails closed to minimal payload.
    proxy_no_tok = _load_proxy(monkeypatch, "shioaji_proxy_health_notok", ENVIRONMENT="production")
    proxy_no_tok.connected = True
    proxy_no_tok._quote_session_up = True
    no_tok_client = TestClient(proxy_no_tok.app, raise_server_exceptions=False)
    no_tok_resp = no_tok_client.get("/health")
    assert no_tok_resp.status_code == 200
    assert no_tok_resp.json() == {"status": "ok", "service": "shioaji-proxy", "ok": True}


def test_health_provenance_exposed_only_when_authenticated(monkeypatch: pytest.MonkeyPatch) -> None:
    sha = "a" * 40
    proxy = _load_proxy(
        monkeypatch,
        "shioaji_proxy_health_prov",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN="unit-proxy-token",
        STOCKVISION_SOURCE_SHA=sha,
    )
    proxy.connected = True
    proxy._quote_session_up = True
    proxy._process_poisoned = False
    client = TestClient(proxy.app, raise_server_exceptions=False)

    anon = client.get("/health")
    assert anon.status_code == 200
    assert "provenance" not in anon.json()
    assert sha not in anon.text

    authed = client.get("/health", headers={"Authorization": "Bearer unit-proxy-token"})
    assert authed.status_code == 200
    assert authed.json()["provenance"] == {"sourceSha": sha, "schema": "v1"}

    monkeypatch.delenv("STOCKVISION_SOURCE_SHA", raising=False)
    authed_empty = client.get("/health", headers={"Authorization": "Bearer unit-proxy-token"})
    assert authed_empty.status_code == 200
    assert authed_empty.json()["provenance"] == {"sourceSha": "", "schema": "v1"}


def test_structural_router_auth_guard_covers_every_route_except_health(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proxy = _load_proxy(
        monkeypatch,
        "shioaji_proxy_router_guard",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN="unit-proxy-token",
    )

    api_routes = [
        route for route in _iter_api_routes(proxy.app.routes)
        if route.path not in _DOCS_PATHS
    ]
    direct_unprotected = [
        route.path
        for route in proxy.app.routes
        if isinstance(route, APIRoute)
        and route.path not in _DOCS_PATHS
        and proxy.require_service_token not in _dependant_calls(route.dependant)
    ]
    assert direct_unprotected == ["/health"]

    protected_routes = [route for route in api_routes if route.path != "/health"]
    expected_protected_paths = {
        "/quote/{symbol}",
        "/quotes",
        "/display-quotes",
        "/snapshots",
        "/execution/stop-watches",
        "/execution/stop-breaches",
        "/snapshot/{symbol}",
        "/kbars/{symbol}",
        "/trend/{symbol}",
        "/market-risk",
        "/orderbook/{symbol}",
        "/orderbooks",
        "/orderbook/watchlist",
        "/twse-chips",
        "/tpex-chips",
    }
    assert len(protected_routes) == 15
    assert {route.path for route in protected_routes} == expected_protected_paths

    for route in protected_routes:
        dep_calls = _dependant_calls(route.dependant)
        assert proxy.require_service_token in dep_calls, (
            f"route {route.path} missing router-level require_service_token dependency"
        )

    # HTTP-level enforcement: every protected route returns 401 without valid Bearer token.
    client = TestClient(proxy.app, raise_server_exceptions=False)
    sample_requests = [
        ("GET", "/quote/2330", None),
        ("POST", "/quotes", {"symbols": ["2330"]}),
        ("POST", "/display-quotes", {"symbols": ["2330"]}),
        ("POST", "/snapshots", {"symbols": ["2330"]}),
        ("POST", "/execution/stop-watches", {"watches": []}),
        ("POST", "/execution/stop-breaches", {}),
        ("GET", "/snapshot/2330", None),
        ("GET", "/kbars/2330", None),
        ("GET", "/trend/2330", None),
        ("GET", "/market-risk", None),
        ("GET", "/orderbook/2330", None),
        ("POST", "/orderbooks", {"symbols": ["2330"]}),
        ("POST", "/orderbook/watchlist", {"symbols": ["2330"]}),
        ("POST", "/twse-chips", {"date": "2026-12-11"}),
        ("POST", "/tpex-chips", {"date": "2026-12-11"}),
    ]
    assert len(sample_requests) == len(protected_routes)
    for method, path, payload in sample_requests:
        resp = client.request(method, path, json=payload)
        assert resp.status_code == 401, (method, path, resp.status_code, resp.text)
        resp_bad = client.request(method, path, json=payload, headers={"Authorization": "Bearer wrong"})
        assert resp_bad.status_code == 401, (method, path, resp_bad.status_code)
