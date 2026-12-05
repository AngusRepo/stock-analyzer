"""The real walk_forward_orchestrator with research arms on and off (fake Modal functions, no cost).

The formal outcome - the published manifest and the orchestrator's return value - is identical with the arms on,
off, or with their spawn failing; the arms are spawned once, after the manifest is published, with the very fold
payload each formal family trained on."""
import copy
import json
from types import SimpleNamespace

import pytest

from app import research_arms
from tests.test_market_challenger_orchestrator import SEVEN, Clock, install, run


def _formal(result, published):
    manifest = copy.deepcopy(published["manifest"])
    manifest["aggregate"].pop("elapsed_s", None)
    out = {k: v for k, v in result.items() if k != "elapsed_s"}
    out["aggregate"] = {k: v for k, v in out["aggregate"].items() if k != "elapsed_s"}
    return json.dumps({"manifest": manifest, "result": out}, sort_keys=True, default=str)


def _run(monkeypatch, *, spawn=None, **extra):
    import modal_app
    clock = Clock()
    published = install(monkeypatch, clock, windows=SEVEN)
    # The fake folds leave the cohort not ready; research spawns only for a ready manifest, so the
    # publication the orchestrator reads back says ready (the recorded `published` manifest is untouched).
    import app.oof_manifest_publisher as publisher
    fake_publish = publisher.publish_oof_manifest

    def publish_ready(bucket, manifest):
        out = fake_publish(bucket, manifest)
        return {**out, "manifest": {**out["manifest"], "status": "ready"}}
    monkeypatch.setattr(publisher, "publish_oof_manifest", publish_ready)
    seen = {"gnn": {}, "timexer": {}, "spawns": [], "published_at_spawn": []}
    for name, key in (("train_gnn_graphsage_universal", "gnn"), ("train_timexer_universal", "timexer")):
        real = getattr(modal_app, name)

        def wrap(real, key):
            async def call(payload):
                seen[key][payload["window_id"]] = copy.deepcopy(payload)
                return await real.remote.aio(payload)
            return SimpleNamespace(remote=SimpleNamespace(aio=call), get_current_stats=getattr(real, "get_current_stats", None))
        monkeypatch.setattr(modal_app, name, wrap(real, key))

    def default_spawn(request):
        seen["spawns"].append(copy.deepcopy(request))
        seen["published_at_spawn"].append("manifest" in published)
        return SimpleNamespace(object_id="fc-research")
    monkeypatch.setattr(modal_app, "research_arm_orchestrator", SimpleNamespace(spawn=spawn or default_spawn))
    result = run(SEVEN, **extra)
    return _formal(result, published), seen


def test_formal_manifest_and_result_identical_with_arms_on_off_or_failing(monkeypatch, timexer_roster):
    on, seen = _run(monkeypatch)
    off, seen_off = _run(monkeypatch, research_arms_disabled=True)

    def boom(request):
        raise RuntimeError("modal down")
    failing, _ = _run(monkeypatch, spawn=boom)
    assert on == off == failing
    assert seen_off["spawns"] == []
    # Nothing of a research arm reaches the manifest (windows, challenger_metrics, aggregate).
    for alias in research_arms.RESEARCH_ARMS:
        assert alias.lower() not in on.lower()
    assert research_arms.RESEARCH_PREFIX not in on


def test_arms_spawned_once_after_publication_with_the_formal_fold_payloads(monkeypatch, timexer_roster):
    # every registered arm, not only the monthly DEFAULT_ARMS: the orchestration contract covers them all
    monkeypatch.setattr(research_arms, "DEFAULT_ARMS", tuple(research_arms.RESEARCH_ARMS))
    _, seen = _run(monkeypatch)
    assert len(seen["spawns"]) == 1 and seen["published_at_spawn"] == [True]
    request = seen["spawns"][0]
    assert request["arms"] == list(research_arms.RESEARCH_ARMS)
    assert request["manifest_path"] == "m.json" and request["manifest_checksum"] == "c"
    from services.active8_release_model_profiles import release_model_payload
    from app.formal_feature_contract import R33_PROFILE
    family = request["family_payloads"]["GNN"]
    assert family == release_model_payload("GNN", schema_version=R33_PROFILE)
    folds = {p["window_id"]: p for p in request["fold_payloads"]}
    assert sorted(folds) == [w["window_id"] for w in SEVEN]
    for wid, formal in seen["gnn"].items():
        # The formal GNN fold payload is exactly the research fold payload plus the family payload.
        assert formal == {**folds[wid], **family}
        arm = research_arms.arm_payload(folds[wid], "GNN_LEAKY", family_payload=family)
        changed = {k for k in arm if arm.get(k) != formal.get(k)}
        assert changed == {"output_model_version", "version", "gnn_conv2_activation", research_arms.PAYLOAD_KEY}


def test_timexer_arm_trains_on_the_formal_timexer_fold_payload(monkeypatch, timexer_roster):
    """A TimeXer arm's payload is the formal TimeXer fold payload (run_date and dataset_snapshot included) plus
    only its version and spec; the market conditioner is added by the runner, never stored in the request."""
    _, seen = _run(monkeypatch)
    request = seen["spawns"][0]
    family = request["family_payloads"]["TimeXer"]
    assert set(family) >= {"run_date", "dataset_snapshot", "settings", "exogenous"}
    # The market arms' blocks are bound to the prep the folds read (app.research_market_arms.cohort_blocks).
    assert request["prep_manifest_checksum"] == family["dataset_snapshot"]["manifest_checksum"]
    folds = {p["window_id"]: p for p in request["fold_payloads"]}
    assert seen["timexer"]
    for wid, formal in seen["timexer"].items():
        assert formal == {**folds[wid], **family}
        arm = research_arms.arm_payload(folds[wid], "TimeXer_MKT9", family_payload=family)
        assert {k for k in arm if arm.get(k) != formal.get(k)} == {"output_model_version", "version",
                                                                    research_arms.PAYLOAD_KEY}
    assert research_arms.MARKET_PAYLOAD_KEY not in json.dumps(request, default=str)


def test_explicit_arm_subset_and_deadline_forwarded(monkeypatch, timexer_roster):
    _, seen = _run(monkeypatch, research_arms=["GNN_LEAKY"], research_arms_deadline_utc="2026-12-07T04:00:00+00:00",
                   research_arms_timexer_parallel=2)
    assert seen["spawns"][0]["research_arms_timexer_parallel"] == 2
    assert seen["spawns"][0]["arms"] == ["GNN_LEAKY"]
    assert seen["spawns"][0]["family_payloads"].keys() == {"GNN"}
    assert seen["spawns"][0]["research_arms_deadline_utc"] == "2026-12-07T04:00:00+00:00"


def test_non_r33_profile_never_spawns(monkeypatch):
    import modal_app
    calls = []
    monkeypatch.setattr(modal_app, "research_arm_orchestrator", SimpleNamespace(spawn=calls.append))
    assert modal_app._spawn_research_arms({}, [], manifest={"cohort_id": "c"}, manifest_path="m", profile_schema="other",
                                          fold_cohort_id="c", batch_count=1, full137=True, feature_semantic="x",
                                          generation_mode="purged_oof") is None
    assert calls == []


def test_a_manifest_that_is_not_ready_spawns_nothing(monkeypatch):
    import modal_app
    from app.formal_feature_contract import R33_PROFILE
    calls = []
    monkeypatch.setattr(modal_app, "research_arm_orchestrator", SimpleNamespace(spawn=calls.append))
    assert modal_app._spawn_research_arms({}, [], manifest={"cohort_id": "c", "status": "failed"}, manifest_path="m",
                                          profile_schema=R33_PROFILE, fold_cohort_id="c", batch_count=1, full137=True,
                                          feature_semantic="x", generation_mode="purged_oof") is None
    assert calls == []


def test_a_hung_spawn_is_abandoned_without_raising(monkeypatch):
    import threading
    import modal_app
    from app.formal_feature_contract import R33_PROFILE
    release = threading.Event()
    monkeypatch.setattr(modal_app, "research_arm_orchestrator", SimpleNamespace(spawn=lambda request: release.wait(5)))
    import concurrent.futures
    real_result = concurrent.futures.Future.result
    monkeypatch.setattr(concurrent.futures.Future, "result", lambda self, timeout=None: real_result(self, 0.05))
    try:
        assert modal_app._spawn_research_arms({}, [], manifest={"cohort_id": "c", "status": "ready"}, manifest_path="m",
                                              profile_schema=R33_PROFILE, fold_cohort_id="c", batch_count=1,
                                              full137=True, feature_semantic="x", generation_mode="purged_oof") is None
    finally:
        release.set()


@pytest.fixture
def timexer_roster(monkeypatch):
    from tests.test_market_challenger_orchestrator import timexer_roster as fixture
    return fixture.__wrapped__(monkeypatch)
