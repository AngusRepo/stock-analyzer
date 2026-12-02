from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services import d1_client  # noqa: E402


class _FakeResponse:
    def __init__(self, status_code: int, text: str = "{}", payload: dict | None = None):
        self.status_code = status_code
        self.text = text
        self._payload = payload or {"success": True, "result": [{"results": [{"ok": 1}]}]}

    def json(self) -> dict:
        return self._payload


def test_d1_post_retries_overloaded_429(monkeypatch):
    calls: list[int] = []

    def fake_post(*_args, **_kwargs):
        calls.append(1)
        if len(calls) == 1:
            return _FakeResponse(429, '{"errors":[{"message":"D1 DB is overloaded"}]}')
        return _FakeResponse(200)

    monkeypatch.setattr(d1_client, "CF_API_TOKEN", "token")
    monkeypatch.setattr(d1_client, "CF_ACCOUNT_ID", "account")
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "db")
    monkeypatch.setattr(d1_client, "httpx", SimpleNamespace(post=fake_post, RequestError=Exception))
    monkeypatch.setattr(d1_client, "_sleep_before_retry", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(d1_client.time, "sleep", lambda _seconds: None)

    rows = d1_client.query("SELECT 1 AS ok")

    assert rows == [{"ok": 1}]
    assert len(calls) == 2


def test_d1_post_recovers_from_single_cloudflare_auth_10000(monkeypatch):
    calls: list[int] = []

    def fake_post(*_args, **_kwargs):
        calls.append(1)
        if len(calls) == 1:
            return _FakeResponse(
                401,
                '{"result":null,"success":false,"errors":[{"code":10000,"message":"Authentication error"}]}',
            )
        return _FakeResponse(200)

    monkeypatch.setattr(d1_client, "CF_API_TOKEN", "token")
    monkeypatch.setattr(d1_client, "CF_ACCOUNT_ID", "account")
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "db")
    monkeypatch.setattr(d1_client, "httpx", SimpleNamespace(post=fake_post, RequestError=Exception))
    monkeypatch.setattr(d1_client, "_sleep_before_retry", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(d1_client.time, "sleep", lambda _seconds: None)

    rows = d1_client.query("SELECT 1 AS ok")

    assert rows == [{"ok": 1}]
    assert len(calls) == 2


def test_d1_post_persistent_auth_10000_still_fails_after_bound(monkeypatch):
    calls: list[int] = []

    def fake_post(*_args, **_kwargs):
        calls.append(1)
        return _FakeResponse(
            401,
            '{"result":null,"success":false,"errors":[{"code":10000,"message":"Authentication error"}]}',
        )

    monkeypatch.setattr(d1_client, "CF_API_TOKEN", "invalid-token")
    monkeypatch.setattr(d1_client, "CF_ACCOUNT_ID", "account")
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "db")
    monkeypatch.setattr(d1_client, "MAX_D1_RETRIES", 2)
    monkeypatch.setattr(d1_client, "httpx", SimpleNamespace(post=fake_post, RequestError=Exception))
    monkeypatch.setattr(d1_client, "_sleep_before_retry", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(d1_client.time, "sleep", lambda _seconds: None)

    with pytest.raises(RuntimeError, match="HTTP 401"):
        d1_client.query("SELECT 1 AS ok")

    assert len(calls) == 3


@pytest.mark.parametrize("transport", ["_post", "_post_raw"])
def test_overload_recovers_after_old_retry_budget(monkeypatch, transport):
    calls, delays = [], []
    def post(*args, **kwargs):
        calls.append(kwargs["json"])
        response = _FakeResponse(429, "D1 DB is overloaded") if len(calls) <= 5 else _FakeResponse(200)
        response.headers = {"Retry-After": "9"}
        return response
    monkeypatch.setattr(d1_client, "_check_env", lambda *args: None)
    monkeypatch.setattr(d1_client, "httpx", SimpleNamespace(post=post, RequestError=Exception))
    monkeypatch.setattr(d1_client.time, "sleep", delays.append)
    monkeypatch.setattr(d1_client.random, "uniform", lambda *args: 0)
    body = {"sql": "SELECT 1"}
    assert getattr(d1_client, transport)(body)["success"]
    assert calls == [body] * 6
    assert delays == [9, 9, 9, 16, 30]


@pytest.mark.parametrize("transport", ["_post", "_post_raw"])
def test_persistent_overload_is_bounded(monkeypatch, transport):
    calls = []
    def post(*args, **kwargs):
        calls.append(1)
        return _FakeResponse(429, "D1 DB is overloaded")
    monkeypatch.setattr(d1_client, "_check_env", lambda *args: None)
    monkeypatch.setattr(d1_client, "httpx", SimpleNamespace(post=post, RequestError=Exception))
    monkeypatch.setattr(d1_client.time, "sleep", lambda seconds: None)
    with pytest.raises(RuntimeError, match="HTTP 429"):
        getattr(d1_client, transport)({"sql": "SELECT 1"})
    assert len(calls) == d1_client.MAX_D1_OVERLOAD_RETRIES + 1


@pytest.mark.parametrize("status", [400, 403])
def test_permanent_error_never_retries(monkeypatch, status):
    monkeypatch.setattr(d1_client, "_check_env", lambda *args: None)
    monkeypatch.setattr(d1_client, "httpx", SimpleNamespace(post=lambda *a, **k: _FakeResponse(status), RequestError=Exception))
    monkeypatch.setattr(d1_client.time, "sleep", lambda seconds: pytest.fail("permanent error slept"))
    with pytest.raises(RuntimeError, match=f"HTTP {status}"):
        d1_client._post({"sql": "SELECT 1"})


def test_overload_retry_log_carries_the_response_code_without_secrets(monkeypatch, caplog):
    # 7429 (D1 overloaded) and an API rate limit are both HTTP 429: only the body tells them apart.
    body = '{"errors":[{"code":7429,"message":"D1 DB is overloaded. Requests queued for too long. secret-token"}]}' + "x" * 400
    response = _FakeResponse(429, body)
    response.headers = {"Retry-After": "0", "Authorization": "Bearer secret-token"}
    monkeypatch.setattr(d1_client, "CF_API_TOKEN", "secret-token")
    monkeypatch.setattr(d1_client.time, "sleep", lambda seconds: None)
    with caplog.at_level("WARNING", logger=d1_client.logger.name):
        assert d1_client._retry_d1_response(response, 0, body)
    message = caplog.records[-1].getMessage()
    assert "http=429" in message and '"code":7429' in message
    assert "secret-token" not in message and "Bearer" not in message
    assert len(message.split(" body=", 1)[1]) == 200


def _raw_env(monkeypatch, responses, calls, sleeps):
    def fake_post(*_args, **kwargs):
        calls.append(kwargs.get("timeout"))
        item = responses[min(len(calls) - 1, len(responses) - 1)]
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(d1_client, "CF_API_TOKEN", "token")
    monkeypatch.setattr(d1_client, "CF_ACCOUNT_ID", "account")
    monkeypatch.setattr(d1_client, "httpx", SimpleNamespace(post=fake_post, RequestError=ConnectionError))
    monkeypatch.setattr(d1_client, "_sleep_before_retry", lambda *_args, **_kwargs: sleeps.append("retry"))
    monkeypatch.setattr(d1_client.time, "sleep", lambda seconds: sleeps.append(seconds))


_RAW_OK = _FakeResponse(200, payload={"success": True, "result": [
    {"success": True, "results": {"columns": ["ok"], "rows": [[1]]}}]})
_OVERLOADED = _FakeResponse(429, '{"errors":[{"message":"D1 DB is overloaded"}]}')


def test_read_raw_batch_default_keeps_the_retry_budget(monkeypatch):
    # The gate's registry lookup (and every other caller) passes no max_attempts: unchanged retries and timeout.
    calls, sleeps = [], []
    _raw_env(monkeypatch, [_OVERLOADED, _OVERLOADED, _RAW_OK], calls, sleeps)
    assert d1_client.read_raw_batch([{"sql": "SELECT 1 AS ok"}], database_id="db") == [[{"ok": 1}]]
    assert calls == [60.0, 60.0, 60.0] and len(sleeps) == 2
    calls.clear(), sleeps.clear()
    _raw_env(monkeypatch, [ConnectionError("down")] * 2 + [_RAW_OK], calls, sleeps)
    assert d1_client.read_raw_batch([{"sql": "SELECT 1 AS ok"}], database_id="db") == [[{"ok": 1}]]
    assert len(calls) == 3 and sleeps == ["retry", "retry"]


def test_read_raw_batch_single_attempt_fails_at_once(monkeypatch):
    for failure in (_OVERLOADED, ConnectionError("down"),
                    _FakeResponse(200, payload={"success": False, "errors": ["D1 DB is overloaded"]})):
        calls, sleeps = [], []
        _raw_env(monkeypatch, [failure, _RAW_OK], calls, sleeps)
        with pytest.raises(RuntimeError):
            d1_client.read_raw_batch([{"sql": "SELECT 1"}], database_id="db", timeout=5.0, max_attempts=1)
        assert calls == [5.0] and sleeps == [], failure
    calls, sleeps = [], []
    _raw_env(monkeypatch, [_OVERLOADED, _RAW_OK], calls, sleeps)
    assert d1_client.read_raw_batch([{"sql": "SELECT 1 AS ok"}], database_id="db", max_attempts=2) == [[{"ok": 1}]]
    assert len(calls) == 2


def test_read_raw_batch_passes_no_attempt_cap_by_default(monkeypatch):
    seen = []
    monkeypatch.setattr(d1_client, "_post_raw", lambda body, **kwargs: seen.append(kwargs) or {
        "result": [{"success": True, "results": {"columns": ["ok"], "rows": [[1]]}}]})
    d1_client.read_raw_batch([{"sql": "SELECT 1"}], database_id="db")
    d1_client.read_raw_batch([{"sql": "SELECT 1"}], database_id="db", timeout=5.0, max_attempts=1)
    assert seen == [{"timeout": 60.0, "database_id": "db"},
                    {"timeout": 5.0, "database_id": "db", "max_attempts": 1}]
