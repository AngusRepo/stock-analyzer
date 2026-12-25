"""Tests for OBS-DEPLOY (board#217) read-only GET /deploy/consistency & service."""
from __future__ import annotations

import asyncio
import datetime as dt
import importlib.util
import json
from pathlib import Path
import time
from types import SimpleNamespace

from fastapi.testclient import TestClient
import pytest

from services import deploy_consistency as dc

REPO_ROOT = Path(__file__).resolve().parents[2]
CTRL_SHA = "a" * 40
OTHER_SHA = "b" * 40
TREE_SHA = "c" * 40
DIGEST_A = "1" * 64
DIGEST_B = "2" * 64


class PermissionDenied(Exception):
    """Fake google.api_core.exceptions.PermissionDenied carrying sensitive resource strings."""


def _load_inventory_names() -> tuple[str, ...]:
    spec = importlib.util.spec_from_file_location(
        "test_inv_ref",
        REPO_ROOT / "tools" / "application_job_inventory.py",
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return tuple(mod.application_jobs())


def _fake_job(
    name: str,
    *,
    env_sha: str = CTRL_SHA,
    label_sha: str = CTRL_SHA,
    digest: str = DIGEST_A,
    generation: int = 12,
    updated_at: dt.datetime | None = None,
    with_execution: bool = True,
) -> SimpleNamespace:
    ts = updated_at or dt.datetime(2026, 12, 13, 11, 19, 0, tzinfo=dt.timezone.utc)
    env_items = [SimpleNamespace(name="STOCKVISION_SOURCE_SHA", value=env_sha)]
    # Deliberately include full Artifact Registry path with project id to test sanitization.
    image = f"asia-east1-docker.pkg.dev/proj-synthetic-001/stockvision/ml-controller@sha256:{digest}"
    container = SimpleNamespace(image=image, env=env_items)
    lce = None
    if with_execution:
        lce = SimpleNamespace(
            name=f"projects/proj-synthetic-001/locations/asia-east1/jobs/{name}/executions/{name}-exec01",
            create_time=dt.datetime(2026, 12, 14, 1, 0, 0, tzinfo=dt.timezone.utc),
            completion_time=dt.datetime(2026, 12, 14, 1, 2, 30, tzinfo=dt.timezone.utc),
            completion_status=SimpleNamespace(name="EXECUTION_SUCCEEDED"),
        )
    return SimpleNamespace(
        name=f"projects/proj-synthetic-001/locations/asia-east1/jobs/{name}",
        generation=generation,
        labels={"stockvision-source-sha": label_sha},
        update_time=ts,
        template=SimpleNamespace(template=SimpleNamespace(containers=[container])),
        latest_created_execution=lce,
    )


class _FakeJobsClient:
    def __init__(self, jobs_by_name: dict[str, object], *, delay_sec: float = 0.0) -> None:
        self._jobs = jobs_by_name
        self._delay = delay_sec
        self.calls: list[str] = []

    def get_job(self, *, request, timeout=None, retry=None):  # noqa: ARG002
        if self._delay:
            time.sleep(self._delay)
        rname = request.name if hasattr(request, "name") else request["name"]
        short = str(rname).rsplit("/", 1)[-1]
        self.calls.append(short)
        val = self._jobs[short]
        if isinstance(val, BaseException):
            raise val
        return val


def _modal_prov(source_sha: str = CTRL_SHA, tree_sha: str = TREE_SHA) -> dict[str, str]:
    return {
        "schema_version": "stockvision-modal-deployment-provenance-v1",
        "source_sha": source_sha,
        "tree_sha": tree_sha,
        "source_branch": "main",
        "scheduler_manifest_sha256": "d" * 64,
    }


def _assert_no_sensitive_strings(payload: dict) -> None:
    dumped = json.dumps(payload)
    for forbidden in ("projects/", ".pkg.dev", "@", "serviceAccount"):
        assert forbidden not in dumped, f"Forbidden substring {forbidden!r} leaked in payload: {dumped}"


@pytest.fixture(autouse=True)
def _reset_cache_and_env(monkeypatch):
    dc.clear_cache()
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", CTRL_SHA)
    monkeypatch.setenv("GCP_PROJECT_ID", "proj-synthetic-001")
    monkeypatch.setenv("GCP_REGION", "asia-east1")
    yield
    dc.clear_cache()


def test_single_source_inventory_and_dockerfile_copy() -> None:
    names = _load_inventory_names()
    assert len(names) == 11
    assert dc._load_application_jobs() == names
    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY tools/application_job_inventory.py /app/tools/application_job_inventory.py" in dockerfile


def test_snapshot_all_aligned_and_sanitized() -> None:
    names = _load_inventory_names()
    jobs_map = {
        name: _fake_job(name, with_execution=(name != "l4-distribution-refresh"))
        for name in names
    }
    fake_jobs = _FakeJobsClient(jobs_map)
    modal_calls: list[str] = []

    async def fake_modal(app_name: str) -> dict[str, str]:
        modal_calls.append(app_name)
        return _modal_prov(CTRL_SHA, TREE_SHA)

    now = dt.datetime(2026, 12, 15, 7, 0, 0, tzinfo=dt.timezone.utc)
    snap = dc.snapshot(now=now, jobs_client=fake_jobs, modal_reader=fake_modal)

    assert snap["read_at"] == "2026-12-15T07:00:00Z"
    assert snap["controller"] == {"source_sha": CTRL_SHA}
    assert snap["aligned"] is True
    assert len(snap["jobs"]) == 11
    assert [j["name"] for j in snap["jobs"]] == list(names)
    assert [m["app"] for m in snap["modal"]] == ["stockvision-ml", "stockvision-strategy-mining"]
    assert sorted(modal_calls) == ["stockvision-ml", "stockvision-strategy-mining"]

    by_name = {j["name"]: j for j in snap["jobs"]}
    p = by_name["pipeline-v2"]
    assert p["read"] == "ok"
    assert p["error"] is None
    assert p["source_sha_env"] == CTRL_SHA
    assert p["source_sha_label"] == CTRL_SHA
    assert p["image_digest"] == DIGEST_A
    assert p["generation"] == 12
    assert p["updated_at"] == "2026-12-13T11:19:00Z"
    assert p["latest_execution"] == {
        "id": "pipeline-v2-exec01",
        "created_at": "2026-12-14T01:00:00Z",
        "completed_at": "2026-12-14T01:02:30Z",
        "status": "EXECUTION_SUCCEEDED",
    }
    assert by_name["l4-distribution-refresh"]["latest_execution"] is None

    for m in snap["modal"]:
        assert m["read"] == "ok"
        assert m["error"] is None
        assert m["source_sha"] == CTRL_SHA
        assert m["tree_sha"] == TREE_SHA

    _assert_no_sensitive_strings(snap)


def test_snapshot_single_job_sha_mismatch_is_not_aligned() -> None:
    names = _load_inventory_names()
    jobs_map = {name: _fake_job(name) for name in names}
    jobs_map["screener-v2"] = _fake_job("screener-v2", env_sha=OTHER_SHA, label_sha=OTHER_SHA)

    snap = dc.snapshot(
        jobs_client=_FakeJobsClient(jobs_map),
        modal_reader=lambda _app: _modal_prov(CTRL_SHA),
    )
    assert snap["aligned"] is False
    _assert_no_sensitive_strings(snap)


def test_snapshot_single_job_digest_mismatch_is_not_aligned() -> None:
    names = _load_inventory_names()
    jobs_map = {name: _fake_job(name) for name in names}
    jobs_map["verify-v2"] = _fake_job("verify-v2", digest=DIGEST_B)

    snap = dc.snapshot(
        jobs_client=_FakeJobsClient(jobs_map),
        modal_reader=lambda _app: _modal_prov(CTRL_SHA),
    )
    assert snap["aligned"] is False
    _assert_no_sensitive_strings(snap)


def test_snapshot_env_and_label_mismatch_is_not_aligned() -> None:
    names = _load_inventory_names()
    jobs_map = {name: _fake_job(name) for name in names}
    jobs_map["pipeline-v2"] = _fake_job("pipeline-v2", env_sha=CTRL_SHA, label_sha=OTHER_SHA)

    snap = dc.snapshot(
        jobs_client=_FakeJobsClient(jobs_map),
        modal_reader=lambda _app: _modal_prov(CTRL_SHA),
    )
    assert snap["aligned"] is False
    _assert_no_sensitive_strings(snap)


def test_snapshot_modal_sha_mismatch_is_not_aligned() -> None:
    names = _load_inventory_names()
    jobs_map = {name: _fake_job(name) for name in names}

    async def modal_reader(app_name: str):
        sha = OTHER_SHA if app_name == "stockvision-strategy-mining" else CTRL_SHA
        return _modal_prov(sha)

    snap = dc.snapshot(jobs_client=_FakeJobsClient(jobs_map), modal_reader=modal_reader)
    assert snap["aligned"] is False
    by_app = {m["app"]: m for m in snap["modal"]}
    assert by_app["stockvision-strategy-mining"]["read"] == "ok"
    assert by_app["stockvision-strategy-mining"]["source_sha"] == OTHER_SHA


def test_snapshot_permission_denied_is_unreadable_and_sanitizes_exception_message() -> None:
    names = _load_inventory_names()
    jobs_map: dict[str, object] = {name: _fake_job(name) for name in names}
    jobs_map["l4-distribution-refresh"] = PermissionDenied(
        "403 Permission denied on projects/proj-synthetic-001/locations/asia-east1/jobs/l4-distribution-refresh "
        "for serviceAccount:ctl@proj-synthetic-001.iam.gserviceaccount.com using asia-east1-docker.pkg.dev/x"
    )

    snap = dc.snapshot(
        jobs_client=_FakeJobsClient(jobs_map),
        modal_reader=lambda _app: _modal_prov(CTRL_SHA),
    )
    assert snap["aligned"] is None
    by_name = {j["name"]: j for j in snap["jobs"]}
    l4 = by_name["l4-distribution-refresh"]
    assert l4["read"] == "unreadable"
    assert l4["error"] == "PermissionDenied"
    assert l4["source_sha_env"] is None
    assert l4["image_digest"] is None
    _assert_no_sensitive_strings(snap)


def test_snapshot_modal_timeout_is_unreadable_and_aligned_is_none() -> None:
    names = _load_inventory_names()
    jobs_map = {name: _fake_job(name) for name in names}

    async def slow_modal(app_name: str):
        if app_name == "stockvision-ml":
            await asyncio.sleep(0.5)
        return _modal_prov(CTRL_SHA)

    snap = dc.snapshot(
        jobs_client=_FakeJobsClient(jobs_map),
        modal_reader=slow_modal,
        modal_timeout=0.05,
    )
    assert snap["aligned"] is None
    by_app = {m["app"]: m for m in snap["modal"]}
    assert by_app["stockvision-ml"]["read"] == "unreadable"
    assert by_app["stockvision-ml"]["error"] == "TimeoutError"
    assert by_app["stockvision-strategy-mining"]["read"] == "ok"
    _assert_no_sensitive_strings(snap)


def test_snapshot_missing_controller_sha_yields_aligned_none(monkeypatch) -> None:
    monkeypatch.delenv("STOCKVISION_SOURCE_SHA", raising=False)
    names = _load_inventory_names()
    jobs_map = {name: _fake_job(name) for name in names}

    snap = dc.snapshot(
        jobs_client=_FakeJobsClient(jobs_map),
        modal_reader=lambda _app: _modal_prov(CTRL_SHA),
    )
    assert snap["controller"] == {"source_sha": None}
    assert snap["aligned"] is None


def test_snapshot_jobs_and_modal_run_concurrently() -> None:
    names = _load_inventory_names()
    jobs_map = {name: _fake_job(name) for name in names}
    fake_jobs = _FakeJobsClient(jobs_map, delay_sec=0.03)

    async def slow_modal(_app_name: str):
        await asyncio.sleep(0.12)
        return _modal_prov(CTRL_SHA)

    t0 = time.monotonic()
    snap = dc.snapshot(jobs_client=fake_jobs, modal_reader=slow_modal)
    elapsed = time.monotonic() - t0
    assert snap["aligned"] is True
    # 10 jobs on 4 threads (~0.09s) + 2 modals (~0.12s each) sequentially would be > 0.33s;
    # concurrently finishes well under 0.28s.
    assert elapsed < 0.28, f"Expected concurrent execution, took {elapsed:.3f}s"


def test_snapshot_300s_cache_reads_once_within_ttl_and_refreshes_jobs_while_caching_modal_30m() -> None:
    assert dc.MODAL_PROVENANCE_TIMEOUT_SECONDS == 25.0
    assert dc.MODAL_CACHE_TTL_SECONDS == 1800.0

    names = _load_inventory_names()
    jobs_map = {name: _fake_job(name) for name in names}
    fake_jobs = _FakeJobsClient(jobs_map)
    modal_count = 0

    async def counting_modal(_app_name: str):
        nonlocal modal_count
        modal_count += 1
        return _modal_prov(CTRL_SHA)

    t0 = dt.datetime(2026, 12, 15, 7, 0, 0, tzinfo=dt.timezone.utc)
    s1 = dc.snapshot(now=t0, jobs_client=fake_jobs, modal_reader=counting_modal)
    assert len(fake_jobs.calls) == 11
    assert modal_count == 2
    assert s1["aligned"] is True

    # Within 300 s -> overall snapshot cached, zero additional upstream reads.
    s2 = dc.snapshot(now=t0 + dt.timedelta(seconds=299), jobs_client=fake_jobs, modal_reader=counting_modal)
    assert len(fake_jobs.calls) == 11
    assert modal_count == 2
    assert s2["read_at"] == s1["read_at"]

    # At 5 m, 15 m, and 29m59s -> jobs refresh every 5 m, but Modal stays cached for 30 m (0 extra calls).
    s3 = dc.snapshot(now=t0 + dt.timedelta(seconds=300), jobs_client=fake_jobs, modal_reader=counting_modal)
    assert len(fake_jobs.calls) == 22
    assert modal_count == 2
    assert s3["read_at"] == "2026-12-15T07:05:00Z"
    assert s3["aligned"] is True

    s4 = dc.snapshot(now=t0 + dt.timedelta(seconds=1500), jobs_client=fake_jobs, modal_reader=counting_modal)
    assert len(fake_jobs.calls) == 33
    assert modal_count == 2
    assert s4["read_at"] == "2026-12-15T07:25:00Z"
    assert s4["aligned"] is True

    # At 29m59s -> still inside both the 5m snapshot TTL (since 25m) and 30m Modal TTL.
    s4b = dc.snapshot(now=t0 + dt.timedelta(seconds=1799), jobs_client=fake_jobs, modal_reader=counting_modal)
    assert len(fake_jobs.calls) == 33
    assert modal_count == 2
    assert s4b["read_at"] == "2026-12-15T07:25:00Z"

    # At >= 1800 s (30 m, 5 m after s4) -> Modal cache expires and reads once more.
    s5 = dc.snapshot(now=t0 + dt.timedelta(seconds=1800), jobs_client=fake_jobs, modal_reader=counting_modal)
    assert len(fake_jobs.calls) == 44
    assert modal_count == 4
    assert s5["read_at"] == "2026-12-15T07:30:00Z"
    assert s5["aligned"] is True


def test_modal_timeout_unreadable_is_not_pinned_for_30m_while_healthy_app_stays_cached() -> None:
    names = _load_inventory_names()
    jobs_map = {name: _fake_job(name) for name in names}
    fake_jobs = _FakeJobsClient(jobs_map)
    calls_by_app: dict[str, int] = {"stockvision-ml": 0, "stockvision-strategy-mining": 0}
    fail_ml = True

    async def flaky_modal(app_name: str):
        calls_by_app[app_name] += 1
        if app_name == "stockvision-ml" and fail_ml:
            await asyncio.sleep(0.5)
        return _modal_prov(CTRL_SHA)

    t0 = dt.datetime(2026, 12, 15, 8, 0, 0, tzinfo=dt.timezone.utc)
    s1 = dc.snapshot(
        now=t0,
        jobs_client=fake_jobs,
        modal_reader=flaky_modal,
        modal_timeout=0.05,
    )
    assert s1["aligned"] is None
    by_app1 = {m["app"]: m for m in s1["modal"]}
    assert by_app1["stockvision-ml"]["read"] == "unreadable"
    assert by_app1["stockvision-ml"]["error"] == "TimeoutError"
    assert by_app1["stockvision-strategy-mining"]["read"] == "ok"
    assert calls_by_app == {"stockvision-ml": 1, "stockvision-strategy-mining": 1}

    # After 5 m snapshot TTL, the healthy app stays cached (still 1 call) while the timed-out app retries & recovers.
    fail_ml = False
    s2 = dc.snapshot(
        now=t0 + dt.timedelta(seconds=300),
        jobs_client=fake_jobs,
        modal_reader=flaky_modal,
        modal_timeout=0.05,
    )
    assert s2["aligned"] is True
    by_app2 = {m["app"]: m for m in s2["modal"]}
    assert by_app2["stockvision-ml"]["read"] == "ok"
    assert by_app2["stockvision-strategy-mining"]["read"] == "ok"
    assert calls_by_app == {"stockvision-ml": 2, "stockvision-strategy-mining": 1}

    # Next 5 m refresh (t+10m): both apps are now cached for 30 m -> 0 additional Modal calls.
    s3 = dc.snapshot(
        now=t0 + dt.timedelta(seconds=600),
        jobs_client=fake_jobs,
        modal_reader=flaky_modal,
        modal_timeout=0.05,
    )
    assert s3["aligned"] is True
    assert calls_by_app == {"stockvision-ml": 2, "stockvision-strategy-mining": 1}


def test_modal_mismatched_sha_is_not_cached_30m_recovers_after_rollout() -> None:
    """CR F1: pre-rollout strategy-mining SHA must NOT be pinned for 30 m; clears on next 5 m poll."""
    names = _load_inventory_names()
    jobs_map = {name: _fake_job(name) for name in names}
    fake_jobs = _FakeJobsClient(jobs_map)
    calls_by_app: dict[str, int] = {"stockvision-ml": 0, "stockvision-strategy-mining": 0}
    mining_sha = OTHER_SHA

    async def rollout_modal(app_name: str):
        calls_by_app[app_name] += 1
        if app_name == "stockvision-strategy-mining":
            return _modal_prov(mining_sha)
        return _modal_prov(CTRL_SHA)

    # t0: 30 s after controller traffic switch; strategy-mining still on previous SHA.
    t0 = dt.datetime(2026, 12, 15, 7, 43, 0, tzinfo=dt.timezone.utc)
    s1 = dc.snapshot(now=t0, jobs_client=fake_jobs, modal_reader=rollout_modal)
    assert s1["aligned"] is False
    by_app1 = {m["app"]: m for m in s1["modal"]}
    assert by_app1["stockvision-ml"]["source_sha"] == CTRL_SHA
    assert by_app1["stockvision-ml"]["read_at"] == "2026-12-15T07:43:00Z"
    assert by_app1["stockvision-strategy-mining"]["source_sha"] == OTHER_SHA
    assert by_app1["stockvision-strategy-mining"]["read_at"] == "2026-12-15T07:43:00Z"
    assert calls_by_app == {"stockvision-ml": 1, "stockvision-strategy-mining": 1}

    # strategy-mining finishes deploying 4 min later; at t0+5m it MUST re-read & recover to aligned=True,
    # while already-aligned stockvision-ml stays served from the 30 m cache (0 extra calls).
    mining_sha = CTRL_SHA
    s2 = dc.snapshot(now=t0 + dt.timedelta(seconds=300), jobs_client=fake_jobs, modal_reader=rollout_modal)
    assert s2["aligned"] is True
    by_app2 = {m["app"]: m for m in s2["modal"]}
    assert by_app2["stockvision-ml"]["read_at"] == "2026-12-15T07:43:00Z"
    assert by_app2["stockvision-strategy-mining"]["source_sha"] == CTRL_SHA
    assert by_app2["stockvision-strategy-mining"]["read_at"] == "2026-12-15T07:48:00Z"
    assert calls_by_app == {"stockvision-ml": 1, "stockvision-strategy-mining": 2}

    # At t0+10m: both apps are now aligned and cached for 30 m -> 0 extra Modal calls.
    s3 = dc.snapshot(now=t0 + dt.timedelta(seconds=600), jobs_client=fake_jobs, modal_reader=rollout_modal)
    assert s3["aligned"] is True
    assert s3["read_at"] == "2026-12-15T07:53:00Z"
    by_app3 = {m["app"]: m for m in s3["modal"]}
    assert by_app3["stockvision-ml"]["read_at"] == "2026-12-15T07:43:00Z"
    assert by_app3["stockvision-strategy-mining"]["read_at"] == "2026-12-15T07:48:00Z"
    assert calls_by_app == {"stockvision-ml": 1, "stockvision-strategy-mining": 2}


def test_route_auth_fail_closed_503_401_and_200(monkeypatch) -> None:
    import main as controller_main

    ctl_val = "controller-only-cred-value"
    mon_val = "monitoring-readonly-cred-value"

    monkeypatch.setattr(controller_main, "_CONTROLLER_TOKEN", ctl_val)
    monkeypatch.delenv("MONITORING_CONTROLLER_READ_TOKEN", raising=False)

    fake_payload = {
        "read_at": "2026-12-15T07:00:00Z",
        "controller": {"source_sha": CTRL_SHA},
        "jobs": [],
        "modal": [],
        "aligned": True,
    }
    snap_calls = 0

    async def _fake_async_snapshot(**_kwargs):
        nonlocal snap_calls
        snap_calls += 1
        return fake_payload

    monkeypatch.setattr(dc, "async_snapshot", _fake_async_snapshot)
    client = TestClient(controller_main.app)

    # 1. Env unset -> HTTP 503 {"status": "unconfigured"} (fail-closed, never invokes snapshot)
    r503 = client.get("/deploy/consistency", headers={"X-Monitoring-Read-Token": mon_val})
    assert r503.status_code == 503
    assert r503.json() == {"status": "unconfigured"}
    assert snap_calls == 0

    # 2. Configure monitoring read token
    monkeypatch.setenv("MONITORING_CONTROLLER_READ_TOKEN", mon_val)

    # Missing header -> 401
    r_missing = client.get("/deploy/consistency")
    assert r_missing.status_code == 401
    assert mon_val not in r_missing.text

    # Wrong header -> 401
    r_wrong = client.get("/deploy/consistency", headers={"X-Monitoring-Read-Token": "wrong-val"})
    assert r_wrong.status_code == 401
    assert mon_val not in r_wrong.text

    # Trying ML_CONTROLLER_SECRET in either header -> 401 (isolated!)
    r_ctl_in_mon = client.get("/deploy/consistency", headers={"X-Monitoring-Read-Token": ctl_val})
    assert r_ctl_in_mon.status_code == 401
    r_ctl_hdr = client.get("/deploy/consistency", headers={"X-Controller-Token": ctl_val})
    assert r_ctl_hdr.status_code == 401

    # Non-ASCII header via direct ASGI scope -> 401 (never 500!)
    from fastapi import HTTPException
    from starlette.requests import Request
    from routers import deploy_consistency as dc_router

    non_ascii_req = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/deploy/consistency",
            "headers": [(b"x-monitoring-read-token", "秘鑰-invalid".encode("utf-8"))],
        }
    )
    with pytest.raises(HTTPException) as exc_non_ascii:
        asyncio.run(dc_router.get_deploy_consistency(non_ascii_req))
    assert exc_non_ascii.value.status_code == 401
    assert snap_calls == 0

    # Valid dedicated read token -> 200
    r_ok = client.get("/deploy/consistency", headers={"X-Monitoring-Read-Token": mon_val})
    assert r_ok.status_code == 200
    assert r_ok.json() == fake_payload
    assert mon_val not in r_ok.text
    assert snap_calls == 1

    # Public /health remains untouched 200
    r_health = client.get("/health")
    assert r_health.status_code == 200
    assert r_health.json()["status"] == "ok"
