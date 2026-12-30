from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def test_finlab_backfill_modal_function_and_spawn_contract_exist() -> None:
    modal_app = (ROOT / "ml-service" / "modal_app.py").read_text(encoding="utf-8")
    modal_client = (ROOT / "ml-controller" / "services" / "modal_client.py").read_text(encoding="utf-8")
    finlab_router = (ROOT / "ml-controller" / "routers" / "finlab.py").read_text(encoding="utf-8")

    assert "def finlab_v4_backfill(payload: dict)" in modal_app
    assert 'modal.Secret.from_name("stockvision-finlab")' in modal_app
    assert "finlab_secret" in modal_app
    assert "secrets=[gcs_secret, cf_secret, finlab_secret, retrain_callback_secret, runtime_env_secret]" in modal_app
    assert "tools import finlab_v4_remote_backfill" in modal_app
    assert "tools import finlab_macro_context_snapshot" in modal_app
    assert "macro_context_writeback" in modal_app
    assert "canonical_rows" in modal_app
    assert "collect_canonical_regime_context_rows" in modal_app
    assert "external_evidence_writeback" in modal_app
    assert "materialize_external_evidence_once" in modal_app
    assert "api/admin/scheduler-callback" in modal_app
    assert "controller_callback_url" in modal_app
    assert "except (Exception, SystemExit) as exc" in modal_app
    assert "FINLAB_CONTROLLER_D1_QUERY_URL" in modal_app
    assert '"CF_D1_MARKET_DB_ID": payload.get("cf_d1_market_db_id")' in modal_app
    assert '"CF_D1_CORE_DB_ID": payload.get("cf_d1_core_db_id")' in modal_app
    assert '"MULTI_D1_ACTIVE_DOMAINS": payload.get("multi_d1_active_domains")' in modal_app
    assert 'payload["cf_d1_market_db_id"] = market_database_id' in finlab_router
    assert 'payload["cf_d1_core_db_id"] = core_database_id' in finlab_router
    assert 'payload["multi_d1_active_domains"] = active_domains' in finlab_router
    assert "X-Controller-Token" in modal_app
    assert "continue_evening_chain" in modal_app
    assert '"--lanes"' in modal_app
    assert '"--source-start-date"' in modal_app
    assert '"--source-end-date"' in modal_app
    assert '"--require-official-market-summary"' in modal_app
    assert "source_start_date: str | None = None" in finlab_router
    assert "source_end_date: str | None = None" in finlab_router
    assert "require_official_market_summary: bool = False" in finlab_router
    assert "def spawn_finlab_v4_backfill(payload: dict)" in modal_client
    assert "await fn.spawn.aio(payload)" in modal_client
    assert "async def cancel_finlab_v4_backfill" in modal_client
    assert "await call.cancel.aio()" in modal_client
    assert '"status": "triggered"' in modal_client
    assert "callback_url" in finlab_router
    assert "controller_d1_query_url" in finlab_router
    assert '@router.post("/backfill/d1/query")' in finlab_router
    assert '@router.post("/backfill/d1/batch")' in finlab_router
    assert '@router.post("/backfill/callback")' in finlab_router
    assert "STOCKVISION_WORKER_URL" in finlab_router
    assert "dispatch_attempt" in finlab_router
    assert "supersede_function_call_id" in finlab_router
    assert "Fail closed" in finlab_router
    assert "cancel_result = await modal_client.cancel_finlab_v4_backfill" in finlab_router
    assert "FinLab V4 backfill started" in modal_app
    assert 'os.environ.setdefault("FINLAB_OFFICIAL_HISTORY_CACHE_PREFIX", "finlab/v4/official-history-cache/v1")' in modal_app


def test_modal_deploy_packages_finlab_tool_and_controller_services() -> None:
    admin_router = (ROOT / "ml-controller" / "routers" / "admin.py").read_text(encoding="utf-8")
    modal_app = (ROOT / "ml-service" / "modal_app.py").read_text(encoding="utf-8")
    requirements = (ROOT / "ml-service" / "requirements.txt").read_text(encoding="utf-8")
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")

    assert 'remote_path="/root/tools"' in modal_app
    assert 'remote_path="/root/services"' in modal_app
    assert '_LOCAL_FINLAB_SOURCE_CONTRACT = _LOCAL_REPO_ROOT / "data" / "finlab_source_contract.json"' in modal_app
    assert 'remote_path="/root/data/finlab_source_contract.json"' in modal_app
    assert "finlab==2.0.13" in requirements
    assert "finlab==2.0.7" not in requirements
    assert "COPY tools/finlab_macro_context_snapshot.py" in dockerfile
    assert "COPY tools/materialize_external_evidence_once.py" in dockerfile
    assert "COPY tools/external_evidence_v4_local_packet.py" in dockerfile


def test_finlab_backfill_uses_controller_d1_proxy_before_cloudflare_rest() -> None:
    tool = (ROOT / "tools" / "finlab_v4_remote_backfill.py").read_text(encoding="utf-8")
    deploy = (ROOT / "deploy_ml_controller.sh").read_text(encoding="utf-8")

    assert "controller_d1_request(sql, params, retry_transient=retry_transient)" in tool
    assert "controller_d1_proxy_configured()" in tool
    assert "controller_d1_batch_execute(statements" in tool
    assert "login_finlab_sdk(login)" in tool
    assert "FINLAB_REFRESH_TOKEN_SECRET" in deploy
    assert "FINLAB_SESSION_ID_SECRET" in deploy
    assert 'ML_CONTROLLER_SECRET_SECRET="${ML_CONTROLLER_SECRET_SECRET:-stockvision-ml-controller-secret:latest}"' in deploy
    assert "ML_CONTROLLER_SECRET=${ML_CONTROLLER_SECRET_SECRET}" in deploy
    assert "ML_CONTROLLER_PUBLIC_URL" in deploy


def test_finlab_external_evidence_failure_alerts_on_its_own_task_without_blocking_evening_chain() -> None:
    modal_app = (ROOT / "ml-service" / "modal_app.py").read_text(encoding="utf-8")
    start = modal_app.index("macro_error =")
    end = modal_app.index("stage_progress.finish('completed' if status", start)
    status_block = modal_app[start:end]

    assert "external_error =" in status_block
    assert "and not macro_error else" in status_block
    assert "and not external_error" not in status_block
    assert '"callback_task": "external-evidence", "continue_evening_chain": False' in status_block
    assert "error=writeback_error" in status_block


def test_finlab_modal_no_write_and_partial_failure_contracts() -> None:
    modal_app = (ROOT / "ml-service" / "modal_app.py").read_text(encoding="utf-8")
    tool = (ROOT / "tools" / "finlab_v4_remote_backfill.py").read_text(encoding="utf-8")
    start = modal_app.index('if payload.get("write_d1", True):', modal_app.index("def finlab_v4_backfill"))
    end = modal_app.index('result["continue_evening_chain"]', start)
    writeback_block = modal_app[start:end]

    assert '"reason": "write_d1_false"' in writeback_block
    assert 'backfill_ready = str(result.get("backfill_status")' in modal_app
    assert "and backfill_ready and not macro_error" in modal_app
    assert 'return 0 if manifest.get("backfill_status") == "ready" else 2' in tool


def test_m6_taxonomy_refresh_skips_the_daily_post_writebacks() -> None:
    """M6: post_writebacks=false skips the macro-context and external-evidence writebacks; the default keeps them."""
    modal_app = (ROOT / "ml-service" / "modal_app.py").read_text(encoding="utf-8")
    start = modal_app.index('payload.get("post_writebacks", True) is False', modal_app.index("def finlab_v4_backfill"))
    end = modal_app.index('result["continue_evening_chain"]', start)
    block = modal_app[start:end]
    skip_end = block.index("elif payload.get(\"write_d1\", True):")
    skipped = block[:skip_end]
    assert '"reason": "post_writebacks_false"' in skipped
    assert "_write_finlab_macro_context_to_d1" not in skipped
    assert "_write_external_evidence_to_d1" not in skipped
    assert "_write_finlab_macro_context_to_d1()" in block[skip_end:]


def test_m6_controller_forwards_post_writebacks_to_modal(monkeypatch) -> None:
    from routers.finlab import FinLabBackfillRunRequest, build_finlab_backfill_modal_payload

    for name in ("STOCKVISION_WORKER_URL", "STOCKVISION_AUTH_TOKEN", "CF_D1_MARKET_DB_ID", "CF_D1_CORE_DB_ID", "MULTI_D1_ACTIVE_DOMAINS"):
        monkeypatch.delenv(name, raising=False)
    taxonomy = build_finlab_backfill_modal_payload(FinLabBackfillRunRequest(
        run_id="finlab-v4-taxonomy-weekly-20261206-1", lanes="security_master,taxonomy_expansion",
        canonical_datasets="finlab_taxonomy_tags", callback_task="finlab-taxonomy-refresh", post_writebacks=False))
    assert taxonomy["post_writebacks"] is False
    assert taxonomy["callback_task"] == "finlab-taxonomy-refresh"
    assert taxonomy["canonical_datasets"] == "finlab_taxonomy_tags"
    assert "canonical_limit_per_dataset" not in taxonomy
    daily = build_finlab_backfill_modal_payload(FinLabBackfillRunRequest(run_id="finlab-v4-daily-20261206-1"))
    assert daily["post_writebacks"] is True
