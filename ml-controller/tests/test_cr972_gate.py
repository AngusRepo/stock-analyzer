"""CR PR #972 repro: production wiring of the A100 gate."""
import json
from pathlib import Path
import pytest
from test_card996_a100_lifecycle_gate import (  # noqa: F401
    RECEIPT_PATH, FULL_FIT_RECEIPT_PATH, LOCK_A, EVIDENCE, _write_table, _run_lifecycle, _subset_registry, Bucket,
    _patch_lifecycle, life)
from routers import walk_forward as wf

SEL = ["LightGBM", "TabM"]
DISPATCH = "walk_forward/oof_cohorts/c-r33/dispatch.json"


def _setup(tmp_path, monkeypatch, grades, receipt):
    table = _write_table(tmp_path, {f"{LOCK_A}|A100": {**grades, "evidence": EVIDENCE}, LOCK_A: {"LightGBM": "E", "TabM": "E", "evidence": EVIDENCE}})
    b = Bucket()
    b.store[RECEIPT_PATH] = json.dumps(receipt).encode()
    reg = _subset_registry(b, SEL); reg["training_run_id"] = "run-1"
    calls, _ = _patch_lifecycle(monkeypatch, selected=SEL, full_fit={"status": "completed", "retry_required": False,
        "run_id": "run-1", "knowledge_cutoff_date": "2026-10-30", "release_registry": reg})
    return b, calls, table


A100 = {"producer_runtime": "colab-a100", "gpu_type": "A100", "lock_sha256": LOCK_A}


def test_all_a100_with_grade_r_passes_using_what_the_router_really_writes(tmp_path, monkeypatch):
    b, calls, table = _setup(tmp_path, monkeypatch, {"LightGBM": "E", "TabM": "R"}, A100)
    b.store[FULL_FIT_RECEIPT_PATH] = json.dumps(A100).encode()
    extra = {}
    if "full_fit_gpu_type" in wf.OofLifecycleRequest.model_fields:
        extra["full_fit_gpu_type"] = "A100"
    b.store[DISPATCH] = json.dumps(wf._oof_dispatch_doc("terminal_completed", cohort_id="c-r33", cadence="monthly",
        oof_producer="colab", full_fit_producer="colab", producer="colab", **extra)).encode()
    res = _run_lifecycle(b, oof_producer="colab", full_fit_producer="colab", equivalence_table_path=table)
    assert res["status"] == "materialized"


def test_en_only_a100_oof_with_modal_full_fit_is_not_blocked_after_training(tmp_path, monkeypatch):
    b, calls, table = _setup(tmp_path, monkeypatch, {"LightGBM": "E", "TabM": "N"}, A100)
    res = _run_lifecycle(b, oof_producer="colab", full_fit_producer="modal", equivalence_table_path=table)
    assert res["status"] == "materialized"


def test_a100_runtime_without_gpu_type_never_reads_l4_row(tmp_path, monkeypatch):
    b, calls, table = _setup(tmp_path, monkeypatch, {"LightGBM": "E", "TabM": "D"},
                             {"producer_runtime": "colab-a100", "lock_sha256": LOCK_A})
    res = _run_lifecycle(b, oof_producer="colab", full_fit_producer="modal", equivalence_table_path=table)
    assert res["status"] == "failed" and calls["dispatch"] == []


def test_l4_oof_with_colab_full_fit_that_really_ran_on_a100_is_blocked(tmp_path, monkeypatch):
    b, calls, table = _setup(tmp_path, monkeypatch, {"LightGBM": "E"},
                             {"producer_runtime": "colab-l4", "gpu_type": "L4", "lock_sha256": LOCK_A})
    b.store[FULL_FIT_RECEIPT_PATH] = json.dumps(A100).encode()
    res = _run_lifecycle(b, oof_producer="colab", full_fit_producer="colab", equivalence_table_path=table)
    assert res["status"] == "failed"


def _router_env(monkeypatch):
    from services import (hmm_market_inputs, r33_monthly_lifecycle, trading_config_loader,
                          training_source_preflight, walk_forward_retrain)
    from test_external_producer_c4 import FakeBucket, _dec_trading_days, _install_fake_modal

    days, bucket, spawned, sealed = _dec_trading_days(), FakeBucket(), [], []

    class _Cfg:
        config = {}

    class _Call:
        object_id = "fc-batch"

    async def spawn(payload):
        spawned.append(payload)
        return _Call()

    async def lifecycle(**kw):
        sealed.append(kw)
        return {"status": "materialized", "cohort_id": kw["cohort_id"]}

    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: _Cfg())
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda *a, **k: {})
    monkeypatch.setattr(training_source_preflight, "sealed_batch_counts", lambda *a, **k: (5, 5))
    monkeypatch.setattr(wf, "_latest_ready_oof_manifest", lambda *a, **k: None)
    monkeypatch.setattr(wf, "_latest_canonical_prep_prefix", lambda *a, **k: "universal/oof_forward_prep_v2/dec-r33")
    monkeypatch.setattr(wf, "_oof_lifecycle_calendar",
                        lambda c, **k: (days, {"cutoff": days[-1], "sequence_gcs_prefix": "universal/sequence_long/dec"}))
    monkeypatch.setattr(hmm_market_inputs, "load_hmm_window_envs", lambda wd, out: None)
    monkeypatch.setattr(r33_monthly_lifecycle, "run_r33_monthly_lifecycle", lifecycle)
    _install_fake_modal(monkeypatch, spawn_walk_forward_orchestrator=spawn)

    def run(producer, **extra):
        import asyncio

        return asyncio.run(wf.run_walk_forward_oof_lifecycle(wf.OofLifecycleRequest(
            cadence="monthly", model_profile_schema_version=wf.R33_PROFILE,
            end_date=days[-1], dry_run=False, promote=False, dispatch_full_fit=True,
            oof_producer=producer, full_fit_producer=producer, **extra)))

    return bucket, spawned, sealed, run


def test_finished_a100_oof_can_still_send_the_whole_batch_back_to_modal(monkeypatch):
    """Full-fit cannot get an A100: grade R forbids a Modal full-fit, so the OOF must be abandonable."""
    from scripts.abandon_external_producer import build_parser, run_abandon
    from services import external_producer as ep

    bucket, spawned, sealed, run = _router_env(monkeypatch)
    cid = run("colab")["cohort_id"]
    bucket.store[ep.oof_manifest_path(cid)] = json.dumps(
        {"status": "ready", "cohort_id": cid, "model_profile_schema_version": wf.R33_PROFILE}).encode()
    run("colab")  # The lifecycle has already accepted the Colab OOF (dispatch -> terminal_completed).
    assert [s["cohort_id"] for s in sealed] == [cid]

    argv = ["--target", "oof", "--cohort-id", cid, "--reason", "full_fit_gpu_unavailable", "--apply"]
    with pytest.raises(ValueError, match="external_abandon_manifest_already_ready"):
        run_abandon(build_parser().parse_args(argv), bucket=bucket)
    bundle = f"r33/monthly_candidates/{cid}/bundle.json"
    bucket.store[bundle] = b"{}"
    with pytest.raises(ValueError, match="external_abandon_bundle_already_sealed"):
        run_abandon(build_parser().parse_args([*argv, "--ready-manifest"]), bucket=bucket)
    del bucket.store[bundle]
    out = run_abandon(build_parser().parse_args([*argv, "--ready-manifest"]), bucket=bucket)
    assert out["status"] == "abandoned"

    res = run("modal")
    assert res["status"] == "spawned" and res["cohort_id"] == f"{cid}-modal"
    assert [p["cohort_id"] for p in spawned] == [f"{cid}-modal"]
    assert spawned[0]["resume_manifest_path"] is None
    assert len(sealed) == 1  # The Colab OOF is not picked up again.
    assert json.loads(bucket.store[ep.oof_dispatch_path(cid)])["status"] == "external_abandoned"


def test_router_persists_and_forwards_the_full_fit_gpu_type(monkeypatch):
    """Without either, grade R is refused only after the whole OOF has been paid for."""
    from services import external_producer as ep

    bucket, _, sealed, run = _router_env(monkeypatch)
    cid = run("colab", full_fit_gpu_type="A100")["cohort_id"]
    assert json.loads(bucket.store[ep.oof_dispatch_path(cid)])["full_fit_gpu_type"] == "A100"
    bucket.store[ep.oof_manifest_path(cid)] = json.dumps(
        {"status": "ready", "cohort_id": cid, "model_profile_schema_version": wf.R33_PROFILE}).encode()
    run("colab", full_fit_gpu_type="A100")
    assert sealed[0]["full_fit_gpu_type"] == "A100"


@pytest.mark.parametrize("gpu", ["A100", None])
def test_job_env_sets_the_full_fit_gpu_type_on_the_request(monkeypatch, gpu):
    import asyncio
    import oof_materialize_job_main as job

    seen = []

    async def lifecycle(req):
        seen.append(req.full_fit_gpu_type)
        return {"status": "pending"}

    monkeypatch.setattr(wf, "run_walk_forward_oof_lifecycle", lifecycle)
    monkeypatch.delenv("OOF_MATERIALIZE_FULL_FIT_GPU_TYPE", raising=False)
    if gpu:
        monkeypatch.setenv("OOF_MATERIALIZE_FULL_FIT_GPU_TYPE", gpu)
    asyncio.run(job._execute_oof_lifecycle(
        cadence="monthly", end_date="2026-12-31", promote=False, dispatch_full_fit=True, expected_cohort_id="c-r33",
        continuation_attempt=1, continuation_only=True, oof_producer="colab", full_fit_producer="colab"))
    assert seen == [gpu]
