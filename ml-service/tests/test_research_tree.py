"""C28-11 tree research arms: train_research_arm_cpu -> app.research_tree -> train_universal_from_gcs.

The research tree fold trains on the formal tree fold's own request (app.wf_tree_fold) with the arm's one
base model, version and spec, and writes only under research_ab/<cohort>/."""
import copy
import hashlib
import json
from types import SimpleNamespace

import numpy as np
import pytest

from app import research_ab_runner as rr
from app import research_arms, research_tree
from app.wf_tree_fold import wf_tree_fold_payload, wf_tree_request_fields

TREE_ARMS = [alias for alias, arm in research_arms.RESEARCH_ARMS.items()
             if arm.modal_function == research_arms.CPU_FUNCTION]
TREE_ONLY_KEYS = {"feature_pool_path", "tree_models", "fold_model_cpcv"}


def test_tree_arms_are_the_data_arms_on_the_cpu_function():
    # LightGBM_NOETF left the registry on 12/06 (servable data variant, app.variant_challengers).
    assert TREE_ARMS == ["LightGBM_SUSPLABEL", "LightGBM_ADJTECH"]
    assert {research_arms.RESEARCH_ARMS[a].base_model for a in TREE_ARMS} <= set(research_tree.TREE_BASES)


def _inline_request_fields_before_extraction(payload):
    """train_wf_tree_window's request fields as written inline up to 8fb2fd71 (frozen copy)."""
    from app.formal_feature_contract import payload_semantic
    gcs_prefix = str(payload.get("prep_gcs_prefix") or "universal").strip().rstrip("/")
    feature_pool_path = payload.get("feature_pool_path") or f"{gcs_prefix}/feature_pool.json"
    return dict(
        feature_semantic_version=payload_semantic(payload), batch_count=payload.get("batch_count", 5),
        models_filter=payload.get("tree_models") or ["XGBoost", "ExtraTrees", "LightGBM"],
        skip_feature_pool=payload.get("skip_feature_pool", False),
        feature_release_mode=payload.get("feature_release_mode"), train_start=payload["train_start"],
        train_end=payload["train_end"], test_start=payload["test_start"], test_end=payload["test_end"],
        gcs_prefix=gcs_prefix, window_id=payload["window_id"], skip_weekly_backup=True,
        feature_pool_path=feature_pool_path, generation_mode=str(payload.get("generation_mode") or "native"),
        cohort_id=payload.get("cohort_id"), fold_id=str(payload.get("fold_id") or payload.get("window_id") or ""),
        output_model_version=payload.get("output_model_version"),
        fold_model_cpcv=str(payload.get("fold_model_cpcv") or "nested_cpcv"))


@pytest.mark.parametrize("extra", [
    {}, {"tree_models": ["LightGBM"]}, {"feature_pool_path": "walk_forward/oof_cohorts/c/w3/feature_pool.json"},
    {"fold_model_cpcv": "outer_test_date_panel"}, {"prep_gcs_prefix": " universal/x/ ", "generation_mode": None},
    {"fold_id": None, "batch_count": 23, "skip_feature_pool": True, "feature_release_mode": "approved_full131_v1"}])
def test_formal_request_fields_unchanged(extra):
    payload = {"window_id": 3, "train_start": "a", "train_end": "b", "test_start": "c", "test_end": "d",
               "cohort_id": "c", "fold_id": "w3", "output_model_version": "c-w3", "generation_mode": "purged_oof",
               **extra}
    payload = {k: v for k, v in payload.items() if v is not None}
    assert wf_tree_request_fields(payload) == _inline_request_fields_before_extraction(payload)


def test_formal_tree_payload_unchanged():
    fold = {"cohort_id": "c", "window_id": 3, "x": 1}
    for models, outer in ((["LightGBM", "ExtraTrees", "XGBoost", "TabM"], False), ({"LightGBM", "GNN"}, True)):
        expected = {**fold, "feature_pool_path": "walk_forward/oof_cohorts/c/w3/feature_pool.json"}
        subset = [m for m in ("XGBoost", "ExtraTrees", "LightGBM") if m in set(models)]
        if len(subset) != 3:
            expected["tree_models"] = subset
        if outer:
            expected["fold_model_cpcv"] = "outer_test_date_panel"
        assert wf_tree_fold_payload(fold, models=models, outer_test_evidence=outer) == expected


# ── formal fold payload == research payload + arm settings ─────────────────────────────────────
def _orchestrate(monkeypatch):
    import modal_app
    import app.oof_manifest_publisher as publisher
    from tests.test_market_challenger_orchestrator import SEVEN, Clock, install, run
    install(monkeypatch, Clock(), windows=SEVEN)
    fake_publish = publisher.publish_oof_manifest

    def publish_ready(bucket, manifest):  # research arms spawn only for a ready manifest
        out = fake_publish(bucket, manifest)
        return {**out, "manifest": {**out["manifest"], "status": "ready"}}
    monkeypatch.setattr(publisher, "publish_oof_manifest", publish_ready)
    seen = {"tree": {}, "spawns": []}
    real = modal_app.train_wf_tree_window.remote.aio

    async def tree(payload):
        seen["tree"][payload["window_id"]] = copy.deepcopy(payload)
        return await real(payload)
    monkeypatch.setattr(modal_app, "train_wf_tree_window", SimpleNamespace(remote=SimpleNamespace(aio=tree)))

    def spawn(request):
        seen["spawns"].append(copy.deepcopy(request))
        return SimpleNamespace(object_id="fc-research")
    monkeypatch.setattr(modal_app, "research_arm_orchestrator", SimpleNamespace(spawn=spawn))
    run(SEVEN)
    return seen


def test_formal_tree_fold_request_is_the_research_request_plus_the_arm(monkeypatch, timexer_roster):
    # every registered arm, not only the monthly DEFAULT_ARMS: the orchestration contract covers them all
    monkeypatch.setattr(research_arms, "DEFAULT_ARMS", tuple(research_arms.RESEARCH_ARMS))
    seen = _orchestrate(monkeypatch)
    assert len(seen["spawns"]) == 1 and seen["tree"]
    request = seen["spawns"][0]
    folds = {p["window_id"]: p for p in request["fold_payloads"]}
    assert sorted(seen["tree"]) == sorted(folds)
    for wid, formal in seen["tree"].items():
        # The formal tree payload is the research fold payload plus the tree-only settings.
        assert {k: v for k, v in formal.items() if k not in TREE_ONLY_KEYS} == folds[wid]
        assert formal["fold_model_cpcv"] == "outer_test_date_panel"
        formal_fields = wf_tree_request_fields(formal)
        for alias in TREE_ARMS:
            base = research_arms.RESEARCH_ARMS[alias].base_model
            job = next(j for j in rr.plan(request) if j["alias"] == alias and j["fold_id"] == f"w{wid}")
            assert job["function"] == research_arms.CPU_FUNCTION
            fields = research_tree.research_tree_request_fields(job["payload"])
            assert fields == {**formal_fields, "models_filter": [base],
                              "output_model_version": f"{formal_fields['output_model_version']}-research-{alias.lower()}"}


def test_research_request_refuses_a_gpu_base_or_a_formal_payload():
    fold = {"cohort_id": "c", "window_id": 1, "fold_id": "w1", "output_model_version": "c-w1",
            "train_start": "a", "train_end": "b", "test_start": "c", "test_end": "d"}
    with pytest.raises(ValueError, match="research_tree_arm_spec_invalid"):
        research_tree.research_tree_request_fields(research_arms.arm_payload(fold, "GNN_LEAKY", family_payload={}))
    with pytest.raises(ValueError, match="research_tree_arm_spec_invalid"):
        research_tree.research_tree_request_fields(fold)


# ── train_research_arm_cpu end to end on a synthetic prep ──────────────────────────────────────
def _arm_job(alias):
    import modal_app
    from services.active8_release_model_profiles import release_model_payload
    from app.formal_feature_contract import FEATURE131_SEMANTIC, R33_PROFILE
    from tests.test_research_data_arms import DAYS
    window = {"window_id": 1, "train_start": DAYS[0], "train_end": DAYS[39], "test_start": DAYS[45],
              "test_end": DAYS[59]}
    fold = modal_app._wf_fold_train_payload({"prep_gcs_prefix": "universal"}, window, cohort_id="c", batch_count=1,
                                            full137=True, feature_semantic=FEATURE131_SEMANTIC,
                                            generation_mode="purged_oof")
    base = research_arms.RESEARCH_ARMS[alias].base_model
    request = {"cohort_id": "c", "arms": [alias], "fold_payloads": [fold],
               "family_payloads": {base: release_model_payload(base, schema_version=R33_PROFILE)}}
    (job,) = rr.plan(request)
    return job


def _train_cpu(monkeypatch, bucket, job):
    import io
    import modal_app
    from app import universal_training as ut
    from app.formal_feature_contract import FEATURES131
    from tests.test_market_conditioner import _raw
    from tests.test_research_data_arms import _panel
    raw = io.BytesIO()  # the data side's synthetic prep (ETF codes among ordinary shares), one batch
    np.savez(raw, **_panel(), missingness_rates=np.zeros(131))
    bucket.values["universal/prep/feature_names.json"] = json.dumps(list(FEATURES131)).encode()
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", raw.getvalue())])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})
    return _raw(modal_app.train_research_arm_cpu)(job["payload"])


# The exclude_etf transform on a research arm (the registry's own NOETF arm became a servable variant on 12/06):
# a test-only arm keeps the research path pinned end to end.
PROBE = "LightGBM_ETFPROBE"


@pytest.fixture
def etf_probe_arm(monkeypatch):
    arm = research_arms.ResearchArm(PROBE, "LightGBM", "test", "ETF rows excluded (research path probe)",
                                    data_transform="exclude_etf", owner="data")
    monkeypatch.setitem(research_arms.RESEARCH_ARMS, PROBE, arm)
    return arm


@pytest.mark.parametrize("alias", [PROBE])
def test_tree_arm_trains_through_the_cpu_function_and_writes_only_under_its_research_prefix(monkeypatch, alias,
                                                                                            etf_probe_arm):
    from tests.test_research_data_arms import Bucket
    bucket = Bucket()
    job = _arm_job(alias)
    result = _train_cpu(monkeypatch, bucket, job)
    assert "error" not in result, result
    written = set(bucket.values) - {"universal/prep/feature_names.json"}
    assert written and all(key.startswith("research_ab/c/") for key in written), sorted(written)
    oof_path = f"research_ab/c/oof/c/w1/{alias.lower()}.npz"
    assert result["oof_artifact"]["path"] == oof_path
    assert result["oof_artifact"]["payload_checksum"] == hashlib.sha256(bucket.values[oof_path]).hexdigest()
    assert result["data_transform"]["transform"] == "exclude_etf"
    receipt = rr.result_receipt_fields(result)
    assert receipt["status"] == "ready" and receipt["oof_artifact"] == oof_path
    import io
    npz = np.load(io.BytesIO(bucket.values[oof_path]), allow_pickle=True)
    meta = json.loads(str(npz["metadata"]))
    assert meta["model_name"] == alias and meta["split_metadata"]["research_arm"]["compare_to"] == "LightGBM"
    assert not any(str(s).startswith("00") for s in npz["symbols"])


def test_a_tree_run_without_the_aliased_oof_is_a_failed_receipt(etf_probe_arm):
    spec = research_arms.research_arm_spec(PROBE, cohort_id="c")
    ok_row = {"model_name": PROBE, "path": "research_ab/c/oof/c/w1/lightgbm_etfprobe.npz",
              "payload_checksum": "x"}
    cases = [
        {"results": {"LightGBM": {"oos_ic": 0.1}}, "oos_artifact": None},
        {"results": {"LightGBM": {"oos_ic": 0.1}}, "oos_artifact": {"individual_artifacts": [
            {**ok_row, "model_name": "LightGBM"}]}},
        {"results": {"LightGBM": {"error": "fit failed"}}, "oos_artifact": {"individual_artifacts": [ok_row]}},
        {"results": {"LightGBM": {"oos_ic": 0.1}}, "oos_artifact": {"individual_artifacts": [
            {**ok_row, "path": "universal/oof/c/w1/lightgbm_etfprobe.npz"}]}},
    ]
    for result in cases:
        shaped = research_tree.research_tree_result(result, spec)
        assert shaped["error"] and rr.result_receipt_fields(shaped)["status"] == "failed"
    shaped = research_tree.research_tree_result(
        {"results": {"LightGBM": {"oos_ic": 0.1}}, "oos_artifact": {"individual_artifacts": [ok_row]}}, spec)
    assert rr.result_receipt_fields(shaped)["status"] == "ready" and shaped["oos_ic"] == 0.1


def test_a_ready_receipt_whose_oof_is_missing_makes_the_modal_report_partial():
    import asyncio
    from tests.test_research_ab_runner import Bucket, Clock, family_loader, request
    bucket, clock = Bucket({"r33/monthly_candidates/c/bundle.json": b"{}"}), Clock()

    async def launch(name, payload):
        async def get():  # ready, but the object it names was never written
            return {"oof_artifact": {"path": "research_ab/c/oof/c/w0/gnn_leaky.npz", "payload_checksum": "x"}}
        return SimpleNamespace(get=SimpleNamespace(aio=get), cancel=SimpleNamespace(aio=None))
    asyncio.run(rr.run(request(), bucket=bucket, launch=launch, clock=clock, sleep=clock.sleep,
                       load_family_oof=family_loader()))
    report = json.loads(bucket.values[rr.report_path("c")])
    assert report["arms"]["GNN_LEAKY"]["errors"] and report["run"]["partial"] is True


@pytest.fixture
def timexer_roster(monkeypatch):
    from tests.test_market_challenger_orchestrator import timexer_roster as fixture
    return fixture.__wrapped__(monkeypatch)
