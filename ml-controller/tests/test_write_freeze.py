"""Card #1019 (SPEC §8.2 #1–#3): Controller & Cloud Run Job write-freeze tests."""
from __future__ import annotations

import asyncio
import json
import logging
import threading
import time

from fastapi.testclient import TestClient
import pytest

import execution_gateway_app
import main as controller_main
from services import kv_client, write_freeze


@pytest.fixture(autouse=True)
def _reset_write_freeze_cache():
    write_freeze.invalidate_write_freeze_cache()
    yield
    write_freeze.invalidate_write_freeze_cache()


def test_parse_write_freeze_raw_matches_p5_contract():
    assert write_freeze.parse_write_freeze_raw(None)[:2] == (False, "absent")
    assert write_freeze.parse_write_freeze_raw("")[:2] == (False, "absent")
    assert write_freeze.parse_write_freeze_raw('{"frozen":true,"at":"2026-12-27T16:00:00Z"}')[:2] == (
        True,
        "json_frozen_true",
    )
    assert write_freeze.parse_write_freeze_raw('{"frozen":false,"at":"2026-12-27T16:00:00Z"}')[:2] == (
        False,
        "json_frozen_false",
    )
    assert write_freeze.parse_write_freeze_raw('{"active":true}')[:2] == (True, "json_active_true")
    assert write_freeze.parse_write_freeze_raw("true")[:2] == (True, "scalar_true")
    assert write_freeze.parse_write_freeze_raw("1")[:2] == (True, "scalar_true")
    assert write_freeze.parse_write_freeze_raw("false")[:2] == (False, "scalar_false")
    assert write_freeze.parse_write_freeze_raw("0")[:2] == (False, "scalar_false")

    frozen, raw_state, _raw_val, malformed = write_freeze.parse_write_freeze_raw("{bad-json")
    assert frozen is False
    assert raw_state == "malformed_value"
    assert malformed is True


def test_check_write_freeze_uses_ttl_cache_and_low_overhead(monkeypatch):
    calls = 0
    clock = [1000.0]

    def fake_get(key: str, timeout: float = 5.0, *, strict: bool = False):
        nonlocal calls
        assert key == write_freeze.WRITE_FREEZE_KV_KEY
        assert strict is True
        calls += 1
        return None

    monkeypatch.setattr(kv_client, "get", fake_get)

    s1 = write_freeze.check_write_freeze(now_monotonic=lambda: clock[0])
    assert s1.frozen is False
    assert s1.cache_hit is False
    assert calls == 1

    clock[0] += 5.0
    s2 = write_freeze.check_write_freeze(now_monotonic=lambda: clock[0])
    assert s2.frozen is False
    assert s2.cache_hit is True
    assert calls == 1

    # Measure cached lookup overhead (5,000 checks, 0 extra KV reads).
    iterations = 5000
    t0 = time.perf_counter()
    for _ in range(iterations):
        s = write_freeze.check_write_freeze(now_monotonic=lambda: clock[0])
        assert s.frozen is False
    elapsed_us = ((time.perf_counter() - t0) * 1_000_000) / iterations
    assert calls == 1
    assert elapsed_us < 200.0, f"Cached lookup too slow: {elapsed_us:.2f} us/call"

    clock[0] += write_freeze.WRITE_FREEZE_CACHE_TTL_SECONDS + 0.1
    s3 = write_freeze.check_write_freeze(now_monotonic=lambda: clock[0])
    assert s3.cache_hit is False
    assert calls == 2


def test_kv_read_failure_fails_open_and_emits_warning(monkeypatch, caplog):
    def boom(key: str, timeout: float = 5.0, *, strict: bool = False):
        raise RuntimeError("kv_read_http_failed:503")

    monkeypatch.setattr(kv_client, "get", boom)

    with caplog.at_level(logging.WARNING, logger=write_freeze.logger.name):
        state = write_freeze.check_write_freeze()

    assert state.frozen is False
    assert state.raw_state == "kv_error"
    assert state.kv_error == "kv_read_http_failed:503"
    assert any("write_freeze_kv_read_failed" in rec.getMessage() for rec in caplog.records)
    assert any("fail_open_allow_write" in rec.getMessage() for rec in caplog.records)

    # Controller HTTP write route proceeds normally (NOT 503) when KV fails.
    monkeypatch.setattr(controller_main, "_CONTROLLER_TOKEN", "test-ctl-secret")
    client = TestClient(controller_main.app)
    res = client.post(
        "/admin/migration_safety_check",
        headers={"X-Controller-Token": "test-ctl-secret"},
        json={},
    )
    assert res.status_code != 503


def test_controller_and_gateway_block_writes_with_503_and_zero_db_writes_when_frozen(monkeypatch):
    monkeypatch.setattr(
        kv_client,
        "get",
        lambda key, timeout=5.0, *, strict=False: json.dumps(
            {"frozen": True, "at": "2026-12-27T16:00:00Z"}
        ),
    )
    monkeypatch.setattr(controller_main, "_CONTROLLER_TOKEN", "test-ctl-secret")

    # Guard against any accidental D1 call.
    from services import d1_client

    db_calls: list[str] = []
    monkeypatch.setattr(d1_client, "execute", lambda *a, **kw: db_calls.append("execute"))
    monkeypatch.setattr(d1_client, "batch_execute", lambda *a, **kw: db_calls.append("batch_execute"))

    ctl_client = TestClient(controller_main.app)
    headers = {"X-Controller-Token": "test-ctl-secret"}
    for path in (
        "/warmup",
        "/admin/migration_safety_check",
        "/verify",
        "/batch-predict",
        "/recommend",
    ):
        resp = ctl_client.post(path, headers=headers, json={})
        assert resp.status_code == 503, f"POST {path} must return 503 when frozen"
        body = resp.json()
        assert body["ok"] is False
        assert body["error"] == write_freeze.WRITE_FREEZE_ERROR_CODE
        assert body["write_freeze"]["active"] is True
        assert resp.headers.get("retry-after") == "60"

    # Execution Gateway write routes must also return 503 when frozen.
    gw_client = TestClient(execution_gateway_app.app)
    for path in ("/v1/execute", "/v1/shadow/validate"):
        resp = gw_client.post(path, json={"packet": {}})
        assert resp.status_code == 503, f"Gateway POST {path} must return 503 when frozen"
        assert resp.json()["error"] == write_freeze.WRITE_FREEZE_ERROR_CODE

    assert db_calls == []


def test_controller_authenticated_status_endpoint_reports_write_freeze_and_rejects_unauth(monkeypatch):
    monkeypatch.setattr(controller_main, "_CONTROLLER_TOKEN", "test-ctl-secret")
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "abcdef0123456789abcdef0123456789abcdef01")
    monkeypatch.setattr(
        kv_client,
        "get",
        lambda key, timeout=5.0, *, strict=False: json.dumps(
            {"frozen": True, "at": "2026-12-27T16:00:00Z"}
        ),
    )

    client = TestClient(controller_main.app)

    # Unauthenticated request MUST be rejected with 401.
    unauth = client.get("/model-status")
    assert unauth.status_code == 401

    # Authenticated request MUST succeed even while frozen and report exact write_freeze state.
    res = client.get("/model-status", headers={"X-Controller-Token": "test-ctl-secret"})
    assert res.status_code == 200
    body = res.json()
    assert body["write_freeze_active"] is True
    wf = body["write_freeze"]
    assert wf["key"] == write_freeze.WRITE_FREEZE_KV_KEY
    assert wf["active"] is True
    assert wf["frozen"] is True
    assert wf["raw_state"] == "json_frozen_true"
    assert wf["service_version"] == controller_main.VERSION
    assert wf["git_sha"] == "abcdef0123456789abcdef0123456789abcdef01"
    assert wf["checked_at_utc"].endswith("Z")
    assert wf["kv_error"] is None

    # Second call hits cache; ?fresh=1 bypasses cache.
    res2 = client.get("/model-status", headers={"X-Controller-Token": "test-ctl-secret"})
    assert res2.json()["write_freeze"]["cache_hit"] is True
    res_fresh = client.get("/model-status?fresh=1", headers={"X-Controller-Token": "test-ctl-secret"})
    assert res_fresh.json()["write_freeze"]["cache_hit"] is False


def test_all_cloud_run_job_entrypoints_exit_cleanly_with_zero_db_writes_when_frozen(monkeypatch, capsys):
    monkeypatch.setattr(
        kv_client,
        "get",
        lambda key, timeout=5.0, *, strict=False: json.dumps(
            {"frozen": True, "at": "2026-12-27T16:00:00Z"}
        ),
    )

    from services import d1_client

    db_calls: list[str] = []
    monkeypatch.setattr(d1_client, "execute", lambda *a, **kw: db_calls.append("execute"))
    monkeypatch.setattr(d1_client, "batch_execute", lambda *a, **kw: db_calls.append("batch_execute"))

    import dataset_snapshot_job_main
    import oof_materialize_job_main
    import optuna_job_main
    import pipeline_job_main
    import s12_structure_job_main
    import screener_job_main
    import strategy_mining_job_main
    import verify_job_main
    from scripts import l4_distribution_refresh_job

    # Verify async Cloud Run jobs exit 0 with structured receipt.
    for mod, expected_job in (
        (pipeline_job_main, "pipeline-v2"),
        (verify_job_main, "verify-v2"),
        (screener_job_main, "screener-v2"),
        (s12_structure_job_main, "s12-structure-batch"),
        (dataset_snapshot_job_main, "dataset-snapshot-export"),
        (oof_materialize_job_main, "active8-oof-materialize"),
    ):
        rc = asyncio.run(mod._run())
        assert rc == 0
        out = capsys.readouterr().out.strip().splitlines()[-1]
        receipt = json.loads(out)
        assert receipt["status"] == "skipped_maintenance_write_freeze"
        assert receipt["job"] == expected_job
        assert receipt["db_writes"] == 0

    # optuna_job_main serves both optuna-research-sweep and weekly-backtest-research.
    for mode, expected_job in (
        ("research_sweep", "optuna-research-sweep"),
        ("weekly_backtest", "weekly-backtest-research"),
    ):
        monkeypatch.setenv("OPTUNA_JOB_MODE", mode)
        rc = asyncio.run(optuna_job_main._run())
        assert rc == 0
        receipt = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
        assert receipt["status"] == "skipped_maintenance_write_freeze"
        assert receipt["job"] == expected_job
        assert receipt["db_writes"] == 0

    # Sync Cloud Run jobs: l4_distribution_refresh_job & strategy_mining_job_main.
    monkeypatch.delenv("CLOUD_RUN_JOB", raising=False)
    l4_distribution_refresh_job.main()
    l4_receipt = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert l4_receipt["status"] == "skipped_maintenance_write_freeze"
    assert l4_receipt["job"] == "l4-distribution-refresh"
    assert l4_receipt["db_writes"] == 0

    sm_rc = strategy_mining_job_main.main()
    assert sm_rc == 0
    sm_receipt = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert sm_receipt["status"] == "skipped_maintenance_write_freeze"
    assert sm_receipt["job"] == "strategy-mining-research"
    assert sm_receipt["db_writes"] == 0

    assert db_calls == [], f"Zero DB writes allowed across all Cloud Run jobs while frozen, saw {db_calls}"


def test_order_requests_do_not_wait_for_a_slow_kv_read(monkeypatch):
    from fastapi import FastAPI

    release = threading.Event()

    def slow_get(*_args, **_kwargs):
        release.wait(5)
        return '{"frozen": true}'

    monkeypatch.setattr(write_freeze.kv_client, "get", slow_get)
    app = FastAPI()
    app.add_middleware(write_freeze.WriteFreezeMiddleware)
    for path in sorted(write_freeze.WRITE_FREEZE_ORDER_PATHS):
        app.post(path)(lambda: {"ok": True})
    try:
        with TestClient(app) as client:
            for path in sorted(write_freeze.WRITE_FREEZE_ORDER_PATHS):
                started = time.monotonic()
                assert client.post(path).status_code == 200
                assert time.monotonic() - started < 1.0
            release.set()
            deadline = time.monotonic() + 3
            while write_freeze.get_cached_write_freeze_if_fresh() is None and time.monotonic() < deadline:
                time.sleep(0.01)
            assert client.post("/v1/execute").status_code == 503
    finally:
        release.set()


def _collect_live_route_paths(app) -> set[str]:
    """Collect registered HTTP paths across FastAPI 0.121 (flattened APIRoute) and 0.137+ (_IncludedRouter)."""
    paths: set[str] = set()

    def _walk(routes, prefix: str = "") -> None:
        for route in routes:
            # FastAPI >= 0.137 stores app.include_router() entries as _IncludedRouter wrappers.
            orig_router = getattr(route, "original_router", None)
            if orig_router is not None:
                ctx = getattr(route, "include_context", None)
                sub_prefix = prefix + (getattr(ctx, "prefix", "") or "")
                _walk(getattr(orig_router, "routes", ()), sub_prefix)
                continue
            route_path = getattr(route, "path", "") or ""
            sub_routes = getattr(route, "routes", None)
            if sub_routes:
                _walk(sub_routes, prefix + route_path)
            elif route_path:
                paths.add(prefix + route_path)

    _walk(app.routes)
    return paths


def test_order_paths_exist_on_the_live_apps():
    gw_paths = _collect_live_route_paths(execution_gateway_app.app)
    ctl_paths = _collect_live_route_paths(controller_main.app)
    live = gw_paths | ctl_paths
    assert write_freeze.WRITE_FREEZE_ORDER_PATHS <= live
    assert {"/v1/execute", "/v1/shadow/validate"} <= gw_paths
    assert {"/finlab/execution/live-submit", "/finlab/execution/live-relay", "/finlab/execution/shadow-relay"} <= ctl_paths


def test_execution_gateway_reports_write_freeze_only_to_authenticated_callers(monkeypatch):
    monkeypatch.setattr(execution_gateway_app, "SERVICE_ROLE", "dedicated_execution_gateway")
    monkeypatch.setattr(execution_gateway_app, "SERVICE_TOKEN", "test-token")
    monkeypatch.setattr(write_freeze.kv_client, "get", lambda *_a, **_k: '{"frozen": true}')
    client = TestClient(execution_gateway_app.app)
    assert client.get("/v1/write-freeze").status_code == 401
    body = client.get("/v1/write-freeze", headers={"Authorization": "Bearer test-token"}).json()
    assert body["write_freeze_active"] is True


def test_cached_flag_plus_kv_edge_cache_expires_inside_the_120s_propagation_wait():
    assert write_freeze.WRITE_FREEZE_CACHE_TTL_SECONDS + 60 <= 90


def test_sa2_sa3_kv_outage_after_freeze_holds_up_to_6h_throttles_discord_30m_and_reports_status(monkeypatch):
    clock = [10_000.0]
    fail_kv = [False]
    sent_alerts: list[tuple[str, str]] = []

    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://discord.example.test/webhook")
    monkeypatch.setattr(write_freeze, "_send_discord_alert", lambda url, msg: sent_alerts.append((url, msg)))
    monkeypatch.setattr(controller_main, "_CONTROLLER_TOKEN", "test-ctl-secret")
    monkeypatch.setattr(execution_gateway_app, "SERVICE_ROLE", "dedicated_execution_gateway")
    monkeypatch.setattr(execution_gateway_app, "SERVICE_TOKEN", "test-gw-token")

    # 0. Routine KV failure (never saw frozen) -> fail-open, NO Discord alert.
    monkeypatch.setattr(kv_client, "get", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("kv_read_http_failed:503")))
    s_routine = write_freeze.check_write_freeze(now_monotonic=lambda: clock[0])
    assert s_routine.frozen is False
    assert s_routine.last_successful_read_at_utc is None
    assert s_routine.last_error == "kv_read_http_failed:503"
    assert sent_alerts == []

    # 1. Reset and read frozen=True successfully.
    write_freeze.invalidate_write_freeze_cache()

    def flaky_get(key: str, timeout: float = 5.0, *, strict: bool = False):
        if fail_kv[0]:
            raise RuntimeError("kv_read_http_failed:502")
        return '{"frozen": true, "at": "2026-12-28T00:00:00Z"}'

    monkeypatch.setattr(kv_client, "get", flaky_get)
    s_ok = write_freeze.check_write_freeze(now_monotonic=lambda: clock[0])
    assert s_ok.frozen is True
    last_ok_utc = s_ok.last_successful_read_at_utc
    assert last_ok_utc is not None and last_ok_utc.endswith("Z")
    assert s_ok.last_error is None

    # 2. KV fails after TTL (within 6h) -> holds freeze, sends 1 Discord alert.
    fail_kv[0] = True
    clock[0] += write_freeze.WRITE_FREEZE_CACHE_TTL_SECONDS + 1.0
    s_held1 = write_freeze.check_write_freeze(now_monotonic=lambda: clock[0])
    assert s_held1.frozen is True
    assert s_held1.raw_state == "kv_error_hold_freeze"
    assert s_held1.stale_freeze_held is True
    assert s_held1.last_successful_read_at_utc == last_ok_utc
    assert s_held1.last_error == "kv_read_http_failed:502"
    assert s_held1.last_error_at_utc is not None
    assert len(sent_alerts) == 1

    # 3. Within 30-minute cooldown -> still frozen, NO duplicate Discord alert.
    clock[0] += 600.0
    s_held2 = write_freeze.check_write_freeze(now_monotonic=lambda: clock[0])
    assert s_held2.frozen is True
    assert len(sent_alerts) == 1

    # 4. After 30-minute cooldown -> still frozen, sends 2nd Discord alert.
    clock[0] += write_freeze.WRITE_FREEZE_DISCORD_ALERT_COOLDOWN_SECONDS
    s_held3 = write_freeze.check_write_freeze(now_monotonic=lambda: clock[0])
    assert s_held3.frozen is True
    assert len(sent_alerts) == 2

    # 5. Controller /model-status and Gateway /v1/write-freeze report last_successful_read_at_utc & last_error.
    ctl_res = TestClient(controller_main.app).get(
        "/model-status",
        headers={"X-Controller-Token": "test-ctl-secret"},
    )
    assert ctl_res.status_code == 200
    ctl_wf = ctl_res.json()["write_freeze"]
    assert ctl_wf["last_successful_read_at_utc"] == last_ok_utc
    assert ctl_wf["last_error"] == "kv_read_http_failed:502"
    assert ctl_wf["last_error_at_utc"] is not None

    gw_res = TestClient(execution_gateway_app.app).get(
        "/v1/write-freeze",
        headers={"Authorization": "Bearer test-gw-token"},
    )
    assert gw_res.status_code == 200
    gw_wf = gw_res.json()["write_freeze"]
    assert gw_wf["last_successful_read_at_utc"] == last_ok_utc
    assert gw_wf["last_error"] == "kv_read_http_failed:502"
    assert gw_wf["last_error_at_utc"] is not None

    # 6. Beyond 6h cap -> recovers to writable (frozen=False) and sends Discord alert.
    clock[0] = 10_000.0 + write_freeze.WRITE_FREEZE_STALE_HOLD_MAX_SECONDS + 60.0
    s_expired = write_freeze.check_write_freeze(now_monotonic=lambda: clock[0])
    assert s_expired.frozen is False
    assert s_expired.raw_state == "kv_error_freeze_hold_expired"
    assert s_expired.stale_freeze_held is False
    assert len(sent_alerts) == 3
    assert "6 小時" in sent_alerts[2][1]


@pytest.mark.parametrize("bad", ["{frozen: true}", '{"frozen":"true"}', '{"frozen":1}', "[]", "null", "nope"])
def test_sa2_unreadable_value_holds_a_seen_freeze_and_fails_open_otherwise(monkeypatch, bad):
    clock = [1_000.0]
    value = ['{"frozen": true}']
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)
    monkeypatch.setattr(kv_client, "get", lambda *a, **k: value[0])
    write_freeze.invalidate_write_freeze_cache()

    def read(raw):
        value[0] = raw
        clock[0] += write_freeze.WRITE_FREEZE_CACHE_TTL_SECONDS + 1
        return write_freeze.check_write_freeze(now_monotonic=lambda: clock[0])

    assert read('{"frozen": true}').frozen is True
    held = read(bad)
    assert held.frozen is True
    assert held.stale_freeze_held is True
    assert read('{"frozen": false}').frozen is False
    assert read(bad).frozen is False
