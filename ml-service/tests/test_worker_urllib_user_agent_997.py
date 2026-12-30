"""Card #997 (Claude SA addendum): verify `User-Agent: stockvision-modal/1.0` on urllib requests
sent from `ml-service` to Cloudflare Worker (and controller scheduler callback).

Without an explicit `User-Agent`, Python `urllib.request` sends `Python-urllib/3.x`, which
Cloudflare rejects with HTTP 403 (error 1010).

Verifies:
1. `app.artifact_digest_client.register` sends `User-Agent: stockvision-modal/1.0` (not `Python-urllib*`).
2. `modal_app._post_worker_scheduler_callback` sends `User-Agent: stockvision-modal/1.0` on BOTH:
   - direct Worker path (both explicit `callback_url` and `STOCKVISION_WORKER_URL` fallback)
   - via-controller path (`controller_callback_url` + `controller_token`)
3. Wire-level header check via `urllib.request.OpenerDirector` confirms default `Python-urllib/*`
   is completely overridden by `stockvision-modal/1.0` (removing `User-Agent` fails these tests).
"""
from __future__ import annotations

import io
import urllib.request

import pytest

from app import artifact_digest_client

EXPECTED_UA = "stockvision-modal/1.0"


class _FakeResp(io.BytesIO):
    def __init__(self, payload: bytes = b'{"status":"ok"}', *, status: int = 200):
        super().__init__(payload)
        self.status = status

    def getcode(self) -> int:
        return self.status

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def _extract_user_agent_headers(req: urllib.request.Request) -> list[str]:
    return [val for key, val in req.header_items() if key.lower() == "user-agent"]


def _effective_wire_user_agent(req: urllib.request.Request) -> str | None:
    """Resolve the exact User-Agent header that `urllib.request.urlopen` puts on the wire
    (applying default `OpenerDirector.addheaders` when the Request lacks an explicit User-Agent)."""
    opener = urllib.request.build_opener()
    # Mirror OpenerDirector._open -> addheaders injection (adds unredirected header only if absent)
    clone = urllib.request.Request(
        req.full_url,
        data=req.data,
        headers=dict(req.header_items()),
        method=req.get_method(),
    )
    for name, value in opener.addheaders:
        name_cap = name.capitalize()
        if not clone.has_header(name_cap):
            clone.add_unredirected_header(name_cap, value)
    return clone.get_header("User-agent")


def test_artifact_digest_client_sends_explicit_modal_user_agent(monkeypatch):
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "test-auth-token")
    monkeypatch.setattr(artifact_digest_client, "_sleep", lambda _s: None)

    captured: list[urllib.request.Request] = []

    def fake_urlopen(req: urllib.request.Request, timeout=None):
        captured.append(req)
        return _FakeResp(status=201)

    monkeypatch.setattr(artifact_digest_client, "_urlopen", fake_urlopen)

    outcome = artifact_digest_client.register(
        artifact_path="walk_forward/w1/hmm_detector.joblib",
        generation="12345",
        sha256="a" * 64,
        artifact_kind="walk_forward_hmm",
        source_ref="cohort-test:w1",
    )
    assert outcome == "registered"
    assert len(captured) == 1

    req = captured[0]
    ua_values = _extract_user_agent_headers(req)
    assert ua_values == [EXPECTED_UA], f"expected explicit User-Agent={EXPECTED_UA!r}, got {ua_values!r}"
    wire_ua = _effective_wire_user_agent(req)
    assert wire_ua == EXPECTED_UA
    assert wire_ua is not None and not wire_ua.startswith("Python-urllib")
    assert req.get_header("Authorization") == "Bearer test-auth-token"
    assert req.get_header("Content-type") == "application/json"


@pytest.mark.parametrize(
    "mode,payload,env_worker_url,expected_url,expected_auth_header,expected_auth_value",
    [
        (
            "direct_worker_explicit_url",
            {
                "run_id": "run-ua-direct-1",
                "run_date": "2026-12-27",
                "callback_url": "https://worker.example.invalid/api/admin/scheduler-callback",
                "callback_token": "worker-bearer-token",
            },
            None,
            "https://worker.example.invalid/api/admin/scheduler-callback",
            "Authorization",
            "Bearer worker-bearer-token",
        ),
        (
            "direct_worker_env_fallback",
            {
                "run_id": "run-ua-direct-2",
                "run_date": "2026-12-27",
                "callback_token": "worker-bearer-token-env",
            },
            "https://worker-env.example.invalid",
            "https://worker-env.example.invalid/api/admin/scheduler-callback",
            "Authorization",
            "Bearer worker-bearer-token-env",
        ),
        (
            "via_controller",
            {
                "run_id": "run-ua-ctrl-1",
                "run_date": "2026-12-27",
                "controller_callback_url": "https://controller.example.invalid/finlab/backfill/callback",
                "controller_token": "controller-secret-token",
                "callback_url": "https://worker.example.invalid/api/admin/scheduler-callback",
                "callback_token": "worker-bearer-token",
            },
            None,
            "https://controller.example.invalid/finlab/backfill/callback",
            "X-controller-token",
            "controller-secret-token",
        ),
    ],
)
def test_post_worker_scheduler_callback_sends_explicit_modal_user_agent_both_paths(
    monkeypatch,
    mode: str,
    payload: dict,
    env_worker_url: str | None,
    expected_url: str,
    expected_auth_header: str,
    expected_auth_value: str,
):
    import modal_app

    if env_worker_url is not None:
        monkeypatch.setenv("STOCKVISION_WORKER_URL", env_worker_url)
    else:
        monkeypatch.delenv("STOCKVISION_WORKER_URL", raising=False)
    monkeypatch.delenv("STOCKVISION_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("ML_CONTROLLER_TOKEN", raising=False)
    monkeypatch.delenv("ML_CONTROLLER_SECRET", raising=False)

    captured: list[urllib.request.Request] = []

    def fake_urlopen(req: urllib.request.Request, timeout=30):
        captured.append(req)
        return _FakeResp(b'{"ok":true}', status=200)

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)

    out = modal_app._post_worker_scheduler_callback(
        payload,
        {"run_id": payload["run_id"], "summary": {"rows": 1}},
        "success",
        "done",
        123,
    )
    assert out["status"] == "ok", f"{mode}: {out}"
    assert len(captured) == 1

    req = captured[0]
    assert req.full_url == expected_url
    ua_values = _extract_user_agent_headers(req)
    assert ua_values == [EXPECTED_UA], f"{mode}: expected User-Agent={EXPECTED_UA!r}, got {ua_values!r}"
    wire_ua = _effective_wire_user_agent(req)
    assert wire_ua == EXPECTED_UA
    assert wire_ua is not None and not wire_ua.startswith("Python-urllib")
    assert req.get_header(expected_auth_header) == expected_auth_value
    assert req.get_header("Content-type") == "application/json"
