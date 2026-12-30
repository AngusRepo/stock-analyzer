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
    for key in (
        "ENVIRONMENT",
        "K_SERVICE",
        "K_REVISION",
        "CLOUD_RUN_JOB",
        "PROXY_SERVICE_TOKEN",
        "PROXY_HEALTH_READ_TOKEN",
        "STOP_BREACH_WEBHOOK_URL",
        "STOP_BREACH_WEBHOOK_TOKEN",
    ):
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
        "/orderbook/protected-holdings",
        "/orderbook/unwatch",
        "/twse-chips",
        "/tpex-chips",
    }
    assert len(protected_routes) == 17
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
        ("POST", "/orderbook/protected-holdings", {"symbols": ["2330"]}),
        ("POST", "/orderbook/unwatch", {"symbols": ["2330"]}),
        ("POST", "/twse-chips", {"date": "2026-12-11"}),
        ("POST", "/tpex-chips", {"date": "2026-12-11"}),
    ]
    assert len(sample_requests) == len(protected_routes)
    for method, path, payload in sample_requests:
        resp = client.request(method, path, json=payload)
        assert resp.status_code == 401, (method, path, resp.status_code, resp.text)
        resp_bad = client.request(method, path, json=payload, headers={"Authorization": "Bearer wrong"})
        assert resp_bad.status_code == 401, (method, path, resp_bad.status_code)


def test_health_read_token_grants_full_health_only_and_is_rejected_on_every_other_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import re
    import httpx

    sha = "b" * 40
    service_token = "unit-service-token-full-scope"
    read_token = "unit-health-read-only-token"
    proxy = _load_proxy(
        monkeypatch,
        "shioaji_proxy_read_token_scope",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN=service_token,
        PROXY_HEALTH_READ_TOKEN=read_token,
        STOCKVISION_SOURCE_SHA=sha,
    )
    proxy.connected = True
    proxy._quote_session_up = True
    proxy._process_poisoned = False
    proxy.watched_orderbook_symbols["2330"] = proxy.time.time() + 3600
    client = TestClient(proxy.app, raise_server_exceptions=False)

    # 1. Read token gets full /health payload (including provenance and orderbook summary).
    read_health = client.get("/health", headers={"Authorization": f"Bearer {read_token}"})
    assert read_health.status_code == 200
    read_body = read_health.json()
    assert read_body["status"] == "ok"
    assert read_body["connected"] is True
    assert read_body["auth_configured"] is True
    assert read_body["health_read_token_configured"] is True
    assert read_body["stop_breach_webhook"] == "disabled"
    assert read_body["provenance"] == {"sourceSha": sha, "schema": "v1"}
    assert "orderbook_watch" in read_body
    assert "orderbook_recovery" in read_body
    assert "subscription_healthy" in read_body

    # 2. Service token continues to get full /health payload.
    svc_health = client.get("/health", headers={"Authorization": f"Bearer {service_token}"})
    assert svc_health.status_code == 200
    assert svc_health.json()["provenance"] == {"sourceSha": sha, "schema": "v1"}

    # 3. Anonymous, wrong, and non-ASCII bearers still get minimal /health payload (never 500).
    for headers in (
        {},
        {"Authorization": "Bearer wrong-token"},
        httpx.Headers([(b"authorization", "Bearer 中文權杖🚀".encode("utf-8"))]),
    ):
        resp = client.get("/health", headers=headers)
        assert resp.status_code == 200
        assert resp.json() == {"status": "ok", "service": "shioaji-proxy", "ok": True}
        assert "provenance" not in resp.json()
        assert "orderbook_watch" not in resp.json()
        assert "stop_breach_webhook" not in resp.json()

    # 4. Dynamic enumeration of EVERY non-/health, non-docs route via app.routes:
    # read token MUST receive 401 (never 200/403/422) on every route and HTTP method.
    other_routes = [
        route
        for route in _iter_api_routes(proxy.app.routes)
        if route.path != "/health" and route.path not in _DOCS_PATHS
    ]
    enumerated_paths = {route.path for route in other_routes}
    assert "/execution/stop-watches" in enumerated_paths
    assert "/orderbook/watchlist" in enumerated_paths
    assert len(other_routes) >= 15

    tested_pairs: set[tuple[str, str]] = set()
    for route in other_routes:
        concrete_path = re.sub(r"\{[^/]+\}", "2330", route.path)
        methods = sorted(m for m in (route.methods or set()) if m not in {"HEAD", "OPTIONS"})
        assert methods, f"route {route.path} has no testable HTTP methods"
        for method in methods:
            kwargs = {"json": {}} if method in {"POST", "PUT", "PATCH"} else {}
            resp_read = client.request(
                method,
                concrete_path,
                headers={"Authorization": f"Bearer {read_token}"},
                **kwargs,
            )
            assert resp_read.status_code == 401, (
                f"read token must be rejected with 401 on {method} {route.path}, got {resp_read.status_code}"
            )
            resp_non_ascii = client.request(
                method,
                concrete_path,
                headers=httpx.Headers([(b"authorization", "Bearer 中文權杖🚀".encode("utf-8"))]),
                **kwargs,
            )
            assert resp_non_ascii.status_code == 401, (
                f"non-ASCII token must be 401 on {method} {route.path}, got {resp_non_ascii.status_code}"
            )
            tested_pairs.add((method, route.path))

    assert ("POST", "/execution/stop-watches") in tested_pairs
    assert ("POST", "/orderbook/watchlist") in tested_pairs


@pytest.mark.parametrize(
    "env_vars",
    [
        {"ENVIRONMENT": "production"},
        {"ENVIRONMENT": "development", "K_SERVICE": "shioaji-proxy"},
        {"ENVIRONMENT": "development", "K_REVISION": "shioaji-proxy-00001-abc"},
        {"ENVIRONMENT": "development", "CLOUD_RUN_JOB": "shioaji-job"},
    ],
)
def test_identical_read_and_service_tokens_fail_closed_on_load_in_production_and_cloud_runtime(
    monkeypatch: pytest.MonkeyPatch, env_vars: dict[str, str]
) -> None:
    same_token = "duplicate-token-must-fail-closed"
    with pytest.raises(RuntimeError, match="PROXY_HEALTH_READ_TOKEN must not equal PROXY_SERVICE_TOKEN"):
        _load_proxy(
            monkeypatch,
            "shioaji_proxy_same_token_prod",
            PROXY_SERVICE_TOKEN=same_token,
            PROXY_HEALTH_READ_TOKEN=same_token,
            **env_vars,
        )


def test_identical_read_and_service_tokens_warn_in_local_development(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    same_token = "duplicate-token-dev-warning"
    proxy = _load_proxy(
        monkeypatch,
        "shioaji_proxy_same_token_dev",
        ENVIRONMENT="development",
        PROXY_SERVICE_TOKEN=same_token,
        PROXY_HEALTH_READ_TOKEN=same_token,
    )
    out = capsys.readouterr().out
    assert "PROXY_HEALTH_READ_TOKEN equals PROXY_SERVICE_TOKEN" in out
    assert same_token not in out
    assert proxy.HEALTH_READ_TOKEN == same_token


def test_stop_breach_webhook_token_never_defaults_to_service_token_and_fails_closed(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    service_token = "unit-service-token-must-never-be-webhook-token"
    read_token = "unit-read-token-for-webhook-health"
    webhook_url = "https://stop-breach.invalid/webhook/secret-path"
    proxy = _load_proxy(
        monkeypatch,
        "shioaji_proxy_webhook_fail_closed",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN=service_token,
        PROXY_HEALTH_READ_TOKEN=read_token,
        STOP_BREACH_WEBHOOK_URL=webhook_url,
    )

    assert proxy.STOP_BREACH_WEBHOOK_TOKEN == ""

    urlopen_calls: list[object] = []

    def _forbid_urlopen(*args, **kwargs):
        urlopen_calls.append((args, kwargs))
        raise AssertionError("urlopen must not be called when STOP_BREACH_WEBHOOK_TOKEN is missing")

    monkeypatch.setattr(proxy.urllib.request, "urlopen", _forbid_urlopen)

    intent_key = "1:2330:2026-12-21:1000:950.0000:full_sell"
    proxy.stop_breaches[intent_key] = {"intent_key": intent_key, "webhook_error": None}
    proxy._dispatch_stop_breach({"intent_key": intent_key, "symbol": "2330"})

    assert len(urlopen_calls) == 0
    assert proxy.stop_breaches[intent_key]["webhook_error"] == "stop_breach_webhook_token_missing"
    logged = capsys.readouterr().out
    assert "stop_breach_webhook_token_missing" in logged
    assert webhook_url not in logged
    assert service_token not in logged

    # Authenticated /health (both read token and service token) reports token_missing; anonymous omits it.
    proxy.connected = True
    proxy._quote_session_up = True
    proxy._process_poisoned = False
    client = TestClient(proxy.app, raise_server_exceptions=False)
    for tok in (read_token, service_token):
        resp = client.get("/health", headers={"Authorization": f"Bearer {tok}"})
        assert resp.status_code == 200
        assert resp.json()["stop_breach_webhook"] == "token_missing"

    anon = client.get("/health")
    assert anon.status_code == 200
    assert "stop_breach_webhook" not in anon.json()


def test_stop_breach_webhook_uses_dedicated_token_when_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service_token = "unit-service-token-not-sent-to-webhook"
    webhook_token = "unit-dedicated-webhook-token"
    webhook_url = "https://stop-breach.invalid/webhook"
    proxy = _load_proxy(
        monkeypatch,
        "shioaji_proxy_webhook_configured",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN=service_token,
        STOP_BREACH_WEBHOOK_URL=webhook_url,
        STOP_BREACH_WEBHOOK_TOKEN=webhook_token,
    )

    seen_headers: list[dict[str, str]] = []

    class _FakeResp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

    def _fake_urlopen(req, timeout=None):
        seen_headers.append(dict(req.header_items()))
        return _FakeResp()

    monkeypatch.setattr(proxy.urllib.request, "urlopen", _fake_urlopen)
    intent_key = "1:2330:2026-12-21:1000:950.0000:full_sell"
    proxy.stop_breaches[intent_key] = {"intent_key": intent_key, "webhook_error": None}
    proxy._dispatch_stop_breach({"intent_key": intent_key, "symbol": "2330"})

    assert len(seen_headers) == 1
    auth_header = seen_headers[0].get("Authorization")
    assert auth_header == f"Bearer {webhook_token}"
    assert service_token not in str(seen_headers[0])

    proxy.connected = True
    proxy._quote_session_up = True
    proxy._process_poisoned = False
    client = TestClient(proxy.app, raise_server_exceptions=False)
    resp = client.get("/health", headers={"Authorization": f"Bearer {service_token}"})
    assert resp.status_code == 200
    assert resp.json()["stop_breach_webhook"] == "configured"


def test_token_comparison_uses_constant_time_compare_digest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proxy = _load_proxy(
        monkeypatch,
        "shioaji_proxy_const_time",
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN="svc-const-time-token",
        PROXY_HEALTH_READ_TOKEN="read-const-time-token",
    )
    calls: list[tuple[bytes, bytes]] = []
    real_compare = proxy.hmac.compare_digest

    def _spy_compare(a, b):
        calls.append((a, b))
        return real_compare(a, b)

    monkeypatch.setattr(proxy.hmac, "compare_digest", _spy_compare)

    assert proxy._token_matches("Bearer svc-const-time-token", proxy.SERVICE_TOKEN) is True
    assert proxy._token_matches("Bearer wrong-token", proxy.SERVICE_TOKEN) is False
    assert proxy._is_authorized_health_request("Bearer read-const-time-token") is True
    assert len(calls) >= 4
    assert all(isinstance(a, bytes) and isinstance(b, bytes) for a, b in calls)


def test_deploy_shioaji_declares_proxy_health_read_token_for_proxy_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys

    repo_root = Path(__file__).resolve().parents[2]
    mod_name = "deploy_shioaji_contract_check"
    deploy_spec = importlib.util.spec_from_file_location(
        mod_name, repo_root / "tools" / "deploy_shioaji.py"
    )
    assert deploy_spec and deploy_spec.loader
    ds = importlib.util.module_from_spec(deploy_spec)
    monkeypatch.setitem(sys.modules, mod_name, ds)
    deploy_spec.loader.exec_module(ds)

    assert ds.SERVICES["proxy"].declared_secrets.get("PROXY_HEALTH_READ_TOKEN") == (
        "stockvision-shioaji-proxy-health-read-token",
        "latest",
    )
    assert "PROXY_HEALTH_READ_TOKEN" not in ds.SERVICES["research"].declared_secrets
