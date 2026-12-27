"""R17 controller routes: pause never needs approval; resume conflicts surface as 409; lost writes are unconfirmed."""

from __future__ import annotations

import pytest
from fastapi import HTTPException

import routers.finlab as finlab
from services.execution_submission_control import SubmissionControlConflict


class FakeControl:
    def __init__(self, fail=None):
        self.fail = fail
        self.calls = []

    def pause(self, **kwargs):
        self.calls.append(("pause", kwargs))
        if self.fail:
            raise self.fail
        return {"status": "live_submission_paused", "receipt": {"sha256": "s"}}

    def resume(self, **kwargs):
        self.calls.append(("resume", kwargs))
        if self.fail:
            raise self.fail
        return {"status": "live_submission_open", "resume_receipt": {"sha256": "r"}}

    def state(self, **kwargs):
        self.calls.append(("state", kwargs))
        return {"status": "live_submission_paused", "reason": "paused", "receipt": None}


def _use(monkeypatch, control):
    monkeypatch.setattr(finlab, "D1SubmissionControl", lambda env=None: control)


def test_pause_route_needs_no_approval_and_lost_write_is_unconfirmed(monkeypatch):
    control = FakeControl()
    _use(monkeypatch, control)
    req = finlab.FinLabPaperReturnRequest(request_id="r1", actor="admin:1", reason="return")
    assert finlab.return_to_paper_route(req)["status"] == "live_submission_paused"
    assert control.calls == [("pause", {"request_id": "r1", "actor": "admin:1", "reason": "return"})]
    failed_control = FakeControl(fail=TimeoutError("d1"))
    _use(monkeypatch, failed_control)
    result = finlab.return_to_paper_route(req)
    assert result["pause_confirmed"] is False and result["status"] == "live_submission_paused"
    # Fallback state read on pause error must use the same fast-fail bounded timeout/attempts as submission-state.
    assert failed_control.calls[-1] == ("state", {"timeout": 3.0, "max_attempts": 1})


def test_resume_route_maps_conflicts_to_409_and_forwards_every_approval_field(monkeypatch):
    from datetime import datetime, timezone
    from services.live_trial import sign_formal_resume_worker_request

    now = datetime(2026, 12, 26, 10, 0, 0, tzinfo=timezone.utc)
    worker_secret = "formal-resume-worker-secret-test"
    env = {"ML_CONTROLLER_SECRET": "svc-tok", "LIVE_TRIAL_RESUME_WORKER_SECRET": worker_secret}
    req = {"request_id": "r2", "actor": "admin:1", "reason": "gate", "approval_scope": "s",
           "approval_expires_at": "2026-12-31T00:00:00+00:00", "gate_receipt_sha256": "a" * 64}
    headers = sign_formal_resume_worker_request(
        secret=worker_secret,
        request_id=req["request_id"],
        approval_scope=req["approval_scope"],
        approval_expires_at=req["approval_expires_at"],
        gate_receipt_sha256=req["gate_receipt_sha256"],
        actor=req["actor"],
        timestamp=int(now.timestamp()),
    )
    control = FakeControl()
    _use(monkeypatch, control)
    # Unsigned call MUST return 422 (SA 12/26 ruling).
    with pytest.raises(HTTPException) as unsigned_exc:
        finlab.resume_live(req, headers={}, env=env, now=now)
    assert unsigned_exc.value.status_code == 422
    assert finlab.resume_live(req, headers=headers, env=env, now=now)["status"] == "live_submission_open"
    assert control.calls[0][1]["gate_receipt_sha256"] == "a" * 64
    assert control.calls[0][1]["actor"] == "admin:1"
    _use(monkeypatch, FakeControl(fail=SubmissionControlConflict("live_resume_approval_mismatch")))
    with pytest.raises(HTTPException) as exc:
        finlab.resume_live(req, headers=headers, env=env, now=now)
    assert exc.value.status_code == 409
    _use(monkeypatch, FakeControl(fail=RuntimeError("d1")))
    assert finlab.resume_live(req, headers=headers, env=env, now=now)["resume_confirmed"] is False


def test_resume_request_requires_full_sha():
    with pytest.raises(Exception):
        finlab.FinLabLiveResumeRequest(request_id="r", actor="a", reason="x", approval_scope="s",
                                       approval_expires_at="t", gate_receipt_sha256="short")


def test_invalid_resume_request_never_echoes_approval_values(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    control = FakeControl()
    _use(monkeypatch, control)
    app = FastAPI()
    app.include_router(finlab.router)
    client = TestClient(app)
    path = next(route.path for route in finlab.router.routes if route.path.endswith("/execution/resume"))
    secret_scope, secret_expiry, short_sha = "wei-scope-7c1", "2026-12-31T09:00:00+08:00", "f00d" * 8
    for body in ({"request_id": "r", "actor": "a", "reason": "x", "approval_scope": secret_scope,
                  "approval_expires_at": secret_expiry, "gate_receipt_sha256": short_sha},
                 {"approval_scope": secret_scope}, [secret_scope], secret_scope):
        response = client.post(path, json=body)
        assert response.status_code == 422 and response.json() == {"detail": "live_resume_request_invalid"}
    for raw in (b'{"approval_scope": "' + secret_scope.encode() + b'", ', b"approval_scope=" + secret_scope.encode(), b""):
        response = client.post(path, content=raw, headers={"Content-Type": "application/json"})
        assert response.status_code == 422
        text = response.text
        assert secret_scope not in text and secret_expiry not in text and short_sha not in text
        assert response.json() == {"detail": "live_resume_request_invalid"}
    assert control.calls == []


def test_submission_state_route_uses_bounded_fast_fail_read(monkeypatch):
    """20s frontend polling route must bound timeout and attempts so D1 429 retries do not pile up."""
    control = FakeControl()
    _use(monkeypatch, control)
    out = finlab.submission_state_route()
    assert out["status"] == "live_submission_paused"
    assert len(control.calls) == 1
    action, kwargs = control.calls[0]
    assert action == "state"
    assert kwargs["max_attempts"] == 1
    assert 0.5 <= float(kwargs["timeout"]) <= 3.0


import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({"execution": "d1"})):
        yield
