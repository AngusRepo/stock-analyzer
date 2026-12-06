"""N13: the daily batch scores each servable market-conditioner challenger under its own alias.

Pins the wiring in batch_prediction._apply_market_challenger_predictions: the alias row is the
stock's formal137 prep row passed through the trainer's apply_block (real serving_row), the
pool status rule is the families', and a failure stays that alias's error."""
import json

import numpy as np
import pytest

from app import batch_prediction, market_conditioner_release as release, r33_prep_rows, tabm_batch_runtime
from app.features import FEATURE_COLS
from app.formal_feature_contract import FEATURES131
from tests.test_market_conditioner_release import _artifact_meta, _blocks, small_market  # noqa: F401
from tests.test_market_conditioner_extra import sessions


class _SumModel:
    def predict(self, x):
        return np.nansum(np.asarray(x, dtype=np.float64), axis=1) * 1e-6


def _ctx(seed):
    row = np.random.default_rng(seed).normal(size=(1, len(FEATURE_COLS))).astype(np.float32)
    return batch_prediction._FeatureBatchContext(req=None, x_latest=row, feature_names=list(FEATURE_COLS),
                                                 prep_only=True)


def _pool(*aliases, status="active"):
    return {"models": {alias: {"status": status, "version": "v1", "gcs_path": f"universal/{alias.lower()}/v1.joblib",
                               "metadata_path": f"universal/{alias.lower()}/metadata_v1.json",
                               "serving_artifact_id": f"{alias}-a1", "checksum": "c" * 64}
                       for alias in aliases}}


@pytest.fixture
def served(monkeypatch):
    """Blocks of one sealed capture; the signal date is its last session."""
    blocks, days = _blocks(sessions(130))
    monkeypatch.setattr(release, "serving_blocks", lambda views, bucket_factory: blocks)
    token = r33_prep_rows.PREP_VIEWS.set({None: {"signal_date": str(days[-1])}})
    yield blocks, days
    r33_prep_rows.PREP_VIEWS.reset(token)


def _tree_artifacts(monkeypatch, blocks, days, calls):
    metas = {}

    def load(alias, **kw):
        calls.append((alias, kw["explicit_path"], kw["expected_artifact_id"]))
        metas.setdefault(alias, _artifact_meta(alias, blocks, days)[1])
        return _SumModel(), metas[alias]

    monkeypatch.setattr(batch_prediction, "_load_feature_artifact", load)
    return metas


def test_tree_alias_scores_the_trainer_row_of_each_stock(monkeypatch, served):
    blocks, days = served
    calls = []
    metas = _tree_artifacts(monkeypatch, blocks, days, calls)
    contexts = [_ctx(1), _ctx(2)]
    aliases = ("LightGBM_MKT0", "ExtraTrees_MKT9")
    batch_prediction._apply_market_challenger_predictions(contexts, _pool(*aliases),
                                                          {**{a: "active" for a in aliases}, "LightGBM": "active"})
    assert [c[0] for c in calls] == list(aliases)  # roster slot order, the alias's own pool identity
    assert calls[1][1:] == ("universal/extratrees_mkt9/v1.joblib", "ExtraTrees_MKT9-a1")
    conditioner = release.serving_conditioner("ExtraTrees_MKT9", blocks)
    for ctx in contexts:
        assert ctx.model_errors == [] and set(ctx.rank_scores) == set(aliases)
        expected = release.serving_row(ctx.x_latest, ctx.feature_names, str(days[-1]), conditioner,
                                       metas["ExtraTrees_MKT9"])
        assert expected.shape[1] == len(metas["ExtraTrees_MKT9"]["feature_names"]) != len(FEATURES131)
        assert ctx.raw_scores["ExtraTrees_MKT9"] == pytest.approx(float(_SumModel().predict(expected)[0]))


def test_a_retired_or_challenger_status_skips_the_alias_like_its_family(monkeypatch, served):
    blocks, days = served
    calls = []
    _tree_artifacts(monkeypatch, blocks, days, calls)
    for status in ("retired", "challenger"):
        ctx = _ctx(3)
        batch_prediction._apply_market_challenger_predictions([ctx], _pool("ExtraTrees_MKT16", status=status),
                                                              {"ExtraTrees_MKT16": status})
        assert calls == [] and ctx.rank_scores == {}
        assert ctx.model_errors == [f"ExtraTrees_MKT16: skipped by model_pool status={status}"]


def test_aliases_outside_the_published_status_are_not_scored(monkeypatch, served):
    monkeypatch.setattr(batch_prediction, "_load_feature_artifact", lambda *a, **k: pytest.fail("loaded"))
    ctx = _ctx(4)
    batch_prediction._apply_market_challenger_predictions([ctx], _pool(), {"LightGBM": "active"})
    assert ctx.rank_scores == {} and ctx.model_errors == []


def test_failures_stay_with_their_alias(monkeypatch, served):
    blocks, days = served
    calls = []
    _tree_artifacts(monkeypatch, blocks, days, calls)
    pool = _pool("ExtraTrees_MKT9", "ExtraTrees_MKT16")
    del pool["models"]["ExtraTrees_MKT9"]["checksum"]  # incomplete frozen identity: that alias only
    broken = _ctx(5)
    broken.x_latest[0, list(FEATURE_COLS).index(FEATURES131[3])] = np.nan  # a non-nullable gap: that stock only
    good = _ctx(6)
    batch_prediction._apply_market_challenger_predictions([broken, good], pool,
                                                          {"ExtraTrees_MKT16": "active", "ExtraTrees_MKT9": "active"})
    assert set(good.rank_scores) == {"ExtraTrees_MKT16"} and "ExtraTrees_MKT16" not in broken.rank_scores
    assert any(e.startswith("ExtraTrees_MKT9: frozen artifact identity incomplete") for e in good.model_errors)
    assert any(e.startswith("ExtraTrees_MKT16: ") for e in broken.model_errors)
    assert not any(e.startswith("ExtraTrees_MKT16: ") for e in good.model_errors)


def test_without_r33_prep_views_every_alias_fails_closed(monkeypatch):
    monkeypatch.setattr(batch_prediction, "_load_feature_artifact", lambda *a, **k: pytest.fail("loaded"))
    token = r33_prep_rows.PREP_VIEWS.set(None)
    try:
        ctx = _ctx(7)
        batch_prediction._apply_market_challenger_predictions([ctx], _pool("TabM_MKT9"), {"TabM_MKT9": "active"})
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)
    assert ctx.rank_scores == {} and ctx.model_errors == ["TabM_MKT9: market_conditioner_requires_r33_prep_views"]


def test_tabm_alias_loads_its_own_artifact_and_checks_its_identity(monkeypatch, served):
    blocks, days = served
    meta = _artifact_meta("TabM_MKT9", blocks, days)[1]
    artifact = type("A", (), {"metadata": meta})()
    seen = []
    monkeypatch.setattr(tabm_batch_runtime, "load_tabm_artifact",
                        lambda pool, model_name: seen.append(model_name) or artifact)
    monkeypatch.setattr(tabm_batch_runtime, "predict_tabm_scores",
                        lambda art, features: _SumModel().predict(features))
    monkeypatch.setattr(batch_prediction, "_require_runtime_artifact_identity",
                        lambda name, art, pool: seen.append(("identity", name, art is artifact)))
    ctx = _ctx(8)
    batch_prediction._apply_market_challenger_predictions([ctx], _pool("TabM_MKT9"), {"TabM_MKT9": "active"})
    assert seen == ["TabM_MKT9", ("identity", "TabM_MKT9", True)]
    assert ctx.model_errors == [] and "TabM_MKT9" in ctx.rank_scores


# ---- TabM runtime under an alias -----------------------------------------------------------------

class _Blob:
    def __init__(self, data):
        self.data = data

    def exists(self):
        return self.data is not None

    def download_to_file(self, buf):
        buf.write(self.data)

    def download_as_text(self):
        return self.data.decode()


class _Bucket:
    def __init__(self, objects):
        self.objects = objects

    def blob(self, path):
        return _Blob(self.objects.get(path))


def _tabm_pool(**entry):
    return {"models": {"TabM_MKT9": {"status": "active", "version": "v1", "gcs_path": "universal/tabm_mkt9/v1.pt",
                                     "metadata_path": "universal/tabm_mkt9/metadata_v1.json", **entry}}}


def test_tabm_alias_entry_needs_its_own_artifact_path():
    with pytest.raises(RuntimeError, match="TabM_MKT9 missing from model_pool.models"):
        tabm_batch_runtime.load_tabm_artifact(pool={"models": {"TabM": {"status": "active"}}}, model_name="TabM_MKT9")
    with pytest.raises(RuntimeError, match="TabM_MKT9 active model_pool entry is missing gcs_path"):
        tabm_batch_runtime.load_tabm_artifact(pool=_tabm_pool(gcs_path=""), model_name="TabM_MKT9")


@pytest.mark.parametrize("metadata_model, message", [
    ("TabM", "TabM registry metadata model mismatch"),  # the family's artifact under an alias row
    ("", "TabM challenger registry metadata model missing"),
])
def test_tabm_alias_refuses_metadata_that_is_not_the_alias(monkeypatch, metadata_model, message):
    pytest.importorskip("torch")
    tabm_batch_runtime.clear_tabm_artifact_cache()
    objects = {"universal/tabm_mkt9/v1.pt": b"weights",
               "universal/tabm_mkt9/metadata_v1.json": json.dumps({"model_name": metadata_model,
                                                                   "version": "v1"}).encode()}
    monkeypatch.setattr(tabm_batch_runtime, "_get_bucket", lambda: _Bucket(objects))
    with pytest.raises(RuntimeError, match=message):
        tabm_batch_runtime.load_tabm_artifact(pool=_tabm_pool(), model_name="TabM_MKT9")


def test_mkt0_needs_no_capture_so_a_missing_capture_fails_only_the_block_arms(monkeypatch, served):
    blocks, days = served
    calls = []
    _tree_artifacts(monkeypatch, blocks, days, calls)

    def no_capture(views, bucket_factory):
        raise ValueError("market_conditioner_serving_capture_missing")
    monkeypatch.setattr(release, "serving_blocks", no_capture)
    assert release.arm_blocks("mkt0") == () and release.arm_blocks("mkt9") and release.arm_blocks("mkt16")
    ctx = _ctx(9)
    batch_prediction._apply_market_challenger_predictions([ctx], _pool("LightGBM_MKT0", "ExtraTrees_MKT9"),
                                                          {"LightGBM_MKT0": "active", "ExtraTrees_MKT9": "active"})
    assert set(ctx.rank_scores) == {"LightGBM_MKT0"}
    assert ctx.model_errors == ["ExtraTrees_MKT9: market_conditioner_serving_capture_missing"]


def test_ml_service_resolver_checks_an_alias_artifact_like_the_controller(monkeypatch, served):
    """The model_pool fallback path (load_d1_champion_pool) must not be fail-open for an alias."""
    from app import serving_resolver as resolver
    blocks, days = served
    meta = {**_artifact_meta("TabM_MKT9", blocks, days)[1], "target_semantic_version": resolver.LABEL_SCHEMA_VERSION}
    monkeypatch.setattr(resolver, "_artifact_metadata", lambda artifact: artifact["_meta"])
    monkeypatch.setattr(resolver, "_require_manifest_checksum", lambda checksum, model_name: checksum)
    good = {"state": "production", "offline_gate_decision": "PASS", "artifact_path": "universal/tabm_mkt9/v1.pt",
            "metadata_path": "m", "checksum": "c", "candidate_type": "oof_full_fit_release", "_meta": meta}
    reason = lambda artifact: resolver._artifact_block_reason(artifact, model_name="TabM_MKT9", artifact_role="alpha")
    assert reason(good) is None
    assert reason({**good, "artifact_path": "u/x.joblib"}) == "artifact_extension_joblib_expected_pt"
    assert reason({**good, "_meta": {**meta, "model_name": "TabM"}}) == "artifact_market_challenger_identity_invalid"
