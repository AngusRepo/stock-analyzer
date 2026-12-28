"""Wei 2026-12-06: LightGBM_NOETF (data variant) and ExtraTrees_MKT18 (market challenger) as servable R33 candidates.

Pins: the walk-forward slot and its fold OOF under the alias (ETF rows out of train and test), the promotion
evidence of both new aliases, the release request/registration of the variant, serving that never scores a row
the variant's training dropped, and ExtraTrees_MKT18 serving parity / a missing HY credit sidecar that leaves the
alias without any score for the day (r33_serving_inputs then aborts the day, like any fully missing member)."""
import hashlib
import io
import json

import numpy as np
import pytest

from app import batch_prediction, market_conditioner as mc, market_conditioner_release as release, r33_prep_rows
from app import variant_challengers as variants
from app.alpha_model_roster import (
    R33_CHALLENGER_BASE, R33_CHALLENGER_MODELS, R33_CHALLENGER_SLOTS, R33_MARKET_CHALLENGER_MODELS, R33_SLOT_ORDER,
    R33_VARIANT_CHALLENGER_BASE, SERVABLE_MODELS, validate_r33_roster,
)
from app.features import FEATURE_COLS
from app.formal_feature_contract import FEATURE131_SEMANTIC, FEATURES131, R33_PROFILE
from tests.test_market_conditioner import credit_block
from tests.test_market_conditioner_extra import sessions
from tests.test_market_conditioner_release import _artifact_meta, _blocks, small_market  # noqa: F401

ALIAS = "LightGBM_NOETF"


def test_roster_allow_list_adds_exactly_the_two_aliases():
    assert R33_CHALLENGER_MODELS[5:9] == ("ExtraTrees_MKT18", "ExtraTrees_MKT16O", "ExtraTrees_MKT18O", ALIAS)
    assert R33_CHALLENGER_BASE["ExtraTrees_MKT18"] == ("ExtraTrees", "mkt18")
    assert R33_VARIANT_CHALLENGER_BASE == {
        ALIAS: ("LightGBM", "noetf"),
        "LightGBM_NOTECH": ("LightGBM", "notech"),
        "LightGBM_CHIPFUND": ("LightGBM", "chipfund"),
        "LightGBM_H20": ("LightGBM", "h20"),
        "MASTER_RESID3": ("MASTER", "resid3"),
        "LightGBM_NOTECH_MKT16O": ("LightGBM", "notech_mkt16o"),
        "LightGBM_CHIPFUND_MKT16O": ("LightGBM", "chipfund_mkt16o"),
        "LightGBM_H20_MKT16O": ("LightGBM", "h20_mkt16o"),
        "ModernNCA_MKT16O": ("ModernNCA", "mkt16o"),
        "MASTER_MKT16O": ("MASTER", "mkt16o"),
        "MASTER_RESID3_MKT16O": ("MASTER", "resid3_mkt16o"),
        "LightGBM_NOETF_CRASH": ("LightGBM", "noetf_crash"),
    }
    assert ALIAS not in R33_MARKET_CHALLENGER_MODELS and "ExtraTrees_MKT18" in R33_MARKET_CHALLENGER_MODELS
    for name in ("LightGBM_MKT18", "TabM_MKT18", "LightGBM_MKT9", "LightGBM_MKT16", "TabM_MKT0", "TabM_MKT16", "ExtraTrees_NOETF"):
        assert name not in SERVABLE_MODELS and name not in R33_SLOT_ORDER
    assert R33_CHALLENGER_SLOTS["et_mkt18"] == "ExtraTrees_MKT18" and R33_CHALLENGER_SLOTS["lgbm_noetf"] == ALIAS
    assert validate_r33_roster(("LightGBM", "GNN", "ExtraTrees_MKT9", "ExtraTrees_MKT18", ALIAS))
    with pytest.raises(ValueError):
        validate_r33_roster((ALIAS, "ExtraTrees_MKT18"))


def test_the_slot_runs_the_variant_fold_function_on_its_base_family():
    import modal_app
    slots = modal_app._oof_challenger_slots(R33_PROFILE)
    assert slots["lgbm_noetf"] == {"modal_function": variants.FOLD_FUNCTION, "payload_config": {
        "challenger_model": "LightGBM", "oof_model_alias": ALIAS, "data_variant": "noetf"}}
    assert "et_mkt18" in slots and slots["et_mkt18"]["payload_config"]["market_conditioner_arm"] == "mkt18"
    trainers = modal_app._oof_challenger_trainers(slots)
    assert trainers["lgbm_noetf"][0] is modal_app.train_wf_tree_variant_challenger
    assert modal_app._oof_challenger_slots("active8-release-model-profiles-v4-timexer-price") == {}


def test_identity_refuses_anything_but_the_registered_variant():
    fold = {"oof_model_alias": ALIAS, "challenger_model": "LightGBM", "output_model_version": "c-w1", "oof_challenger": True}
    ident = variants.identity(fold, release=False)
    assert ident == {"model": "LightGBM", "alias": ALIAS, "variant": "noetf", "data_transform": "exclude_etf",
                     "release": False, "version": "c-w1-lightgbm_noetf"}
    assert "version" not in variants.identity({"oof_model_alias": ALIAS}, release=True)
    for bad, match in (({**fold, "oof_model_alias": "LightGBM_MKT0"}, "variant_challenger_unknown"),
                       ({**fold, "challenger_model": "ExtraTrees"}, "payload_mismatch"),
                       ({**fold, "data_transform": "suspension_label"}, "payload_mismatch"),
                       ({**fold, "oof_challenger": False}, "oof_fold_required")):
        with pytest.raises(ValueError, match=match):
            variants.identity(bad, release=False)


# ── fold OOF end to end through the Modal function, on the research data side's synthetic prep ──────────
def _fold_payload():
    import modal_app
    from services.active8_release_model_profiles import release_model_payload
    from tests.test_research_data_arms import DAYS
    window = {"window_id": 1, "train_start": DAYS[0], "train_end": DAYS[39], "test_start": DAYS[45], "test_end": DAYS[59]}
    fold = modal_app._wf_fold_train_payload({"prep_gcs_prefix": "universal"}, window, cohort_id="c", batch_count=1,
                                            full137=True, feature_semantic=FEATURE131_SEMANTIC, generation_mode="purged_oof")
    # What walk_forward_orchestrator sends a data-variant slot: fold payload, base family payload, slot config.
    return {**fold, **release_model_payload("LightGBM", schema_version=R33_PROFILE),
            **variants.LIFECYCLE_SLOTS["lgbm_noetf"]["payload_config"], "oof_challenger": True}


def test_fold_writes_the_alias_oof_without_etf_rows_under_the_formal_prefix(monkeypatch):
    import modal_app
    from app import universal_training as ut
    from app.oof_challengers import challenger_metric
    from tests.test_market_conditioner import _raw
    from tests.test_research_data_arms import Bucket, _panel
    bucket, raw = Bucket(), io.BytesIO()
    np.savez(raw, **_panel(), missingness_rates=np.zeros(131))
    bucket.values["universal/prep/feature_names.json"] = json.dumps(list(FEATURES131)).encode()
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", raw.getvalue())])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})
    result = _raw(modal_app.train_wf_tree_variant_challenger)(_fold_payload())
    assert "error" not in result, result
    oof_path = "universal/oof/c/w1/lightgbm_noetf.npz"
    assert result["oof_artifact"]["path"] == oof_path and result["model"] == ALIAS
    assert not any(key.startswith("research_ab/") for key in bucket.values)
    metric = challenger_metric(result)
    assert metric["status"] == "ready" and metric["model"] == ALIAS
    assert metric["artifact_checksum"] == hashlib.sha256(bucket.values[oof_path]).hexdigest()
    npz = np.load(io.BytesIO(bucket.values[oof_path]), allow_pickle=True)
    meta = json.loads(str(npz["metadata"]))
    assert meta["model_name"] == ALIAS and meta["cohort_id"] == "c" and meta["fold_id"] == "w1"
    receipt = meta["split_metadata"]["variant_challenger"]
    assert receipt["transform"] == "exclude_etf" and receipt["symbols_dropped"] == 3 and receipt["rows_dropped"] > 0
    assert not any(str(s).startswith("00") for s in npz["symbols"])
    # The formal LightGBM fold files are untouched: the variant writes under its own version and alias.
    assert "universal/oof/c/w1/lightgbm.npz" not in bucket.values


# ── promotion evidence of both new aliases ────────────────────────────────────────────────────────────────
def _window(i, slots):
    return {"window_id": i, "model_metrics": {
        family: {"status": "ready", "oof_artifact": f"{family}-{i}", "coverage": 0.9} for family in ("LightGBM", "ExtraTrees")},
        "challenger_metrics": {slot: {"status": "ready", "oof_artifact": f"{slot}-{i}", "oos_ic": 0.02} for slot in slots}}


def _date_ics(path):
    rows = 80 if path.startswith("lgbm_noetf") else 100
    return [{"rank_ic": 0.03, "test_rows": rows}]


def test_promotion_evidence_covers_the_variant_and_et_mkt18_but_not_the_oof_only_slots():
    seen = []

    def build(**kw):
        seen.append(kw)
        return {"decision": "PASS", "passed": True, "folds": len(kw["fold_metrics"])}
    windows = [_window(i, ("et_mkt18", "lgbm_noetf", "lgbm_mkt18", "tabm_mkt18")) for i in range(7)]
    evidence = release.challenger_promotion_evidence(windows, _date_ics, build)
    assert set(evidence) == {"ExtraTrees_MKT18", ALIAS}
    assert evidence[ALIAS]["challenger_base"] == "LightGBM" and evidence["ExtraTrees_MKT18"]["challenger_base"] == "ExtraTrees"
    by_model = {kw["model"]: kw for kw in seen}
    # The variant's coverage is its base fold's scaled by its share of the base's scored rows (ETF rows dropped).
    assert [row["coverage"] for row in by_model[ALIAS]["fold_metrics"]] == pytest.approx([0.9 * 0.8] * 7)
    assert by_model[ALIAS]["family"] == by_model["ExtraTrees_MKT18"]["family"] == "tree"


# ── release (full-fit) ────────────────────────────────────────────────────────────────────────────────────
def test_release_request_is_the_tree_group_narrowed_to_lightgbm_with_the_transform():
    from services.active8_release_model_profiles import release_model_payload
    tree = {"tree_models": ["LightGBM", "ExtraTrees"], "models_filter": None, "train_start": "x", "window_id": 1,
            "dataset_snapshot": {"a": 1}, "output_model_version": "v1", "skip_feature_pool": True}
    payload = release_model_payload(ALIAS, schema_version=R33_PROFILE)
    assert payload["data_transform"] == "exclude_etf" and payload["feature_release_mode"] == "approved_full131_v1"
    children = variants.release_children([ALIAS], tree_payload=tree, model_payload=lambda a: release_model_payload(
        a, schema_version=R33_PROFILE))
    request = children[ALIAS]["payload"]
    assert children[ALIAS]["function"] == variants.RELEASE_FUNCTION
    assert request["models_filter"] == request["tree_models"] == ["LightGBM"] and "train_start" not in request
    assert request["oof_model_alias"] == ALIAS and request["dataset_snapshot"] == {"a": 1}
    assert variants.identity(request, release=True)["data_transform"] == "exclude_etf"
    assert variants.release_variants(["LightGBM", "ExtraTrees_MKT18", ALIAS]) == [ALIAS]
    assert release.release_challengers(["LightGBM", "ExtraTrees_MKT18", ALIAS]) == ["ExtraTrees_MKT18"]


def _variant_meta(receipt=None):
    ident = {"model": "LightGBM", "alias": ALIAS, "variant": "noetf", "data_transform": "exclude_etf",
             "receipt": receipt or {"transform": "exclude_etf", "rows_in": 10, "rows_out": 8}}
    return {"model_name": ALIAS, "feature_names": list(FEATURES131),
            "variant_challenger": variants.artifact_variant_metadata(ident)}


def test_release_result_and_metadata_blockers_take_the_variant_block_only():
    from services.active8_release_model_profiles import market_challenger_metadata_blocker
    meta = _variant_meta()
    assert market_challenger_metadata_blocker(ALIAS, meta) is None
    assert market_challenger_metadata_blocker(ALIAS, {**meta, "model_name": "LightGBM"}) == "identity"
    bad = {**meta, "variant_challenger": {**meta["variant_challenger"], "receipt": {"transform": "exclude_etf"}}}
    assert market_challenger_metadata_blocker(ALIAS, bad) == "receipt"
    assert market_challenger_metadata_blocker(ALIAS, {"model_name": ALIAS}) == "identity"
    with pytest.raises(ValueError, match="receipt_invalid"):
        _variant_meta({"transform": "suspension_label", "rows_out": 1})
    registration = {"status": "registered", "metadata": meta}
    assert variants.release_result(ALIAS, {"artifact_registrations": {ALIAS: registration}}) == {
        "model": ALIAS, "registration": registration}
    family_only = {"artifact_registrations": {"LightGBM": {"metadata": {**meta, "model_name": "LightGBM"}}}}
    assert variants.release_result(ALIAS, family_only)["error"] == "variant_challenger_release_artifact_missing"
    assert variants.release_result(ALIAS, {"error": "boom"}) == {"model": ALIAS, "error": "boom"}


# ── serving ───────────────────────────────────────────────────────────────────────────────────────────────
class _SumModel:
    def predict(self, x):
        return np.nansum(np.asarray(x, dtype=np.float64), axis=1) * 1e-6


def _ctx(seed, symbol):
    from types import SimpleNamespace
    row = np.random.default_rng(seed).normal(size=(1, len(FEATURE_COLS))).astype(np.float32)
    return batch_prediction._FeatureBatchContext(req=SimpleNamespace(symbol=symbol), x_latest=row,
                                                 feature_names=list(FEATURE_COLS), prep_only=True)


def _pool(*aliases):
    return {"models": {alias: {"status": "active", "version": "v1", "gcs_path": f"universal/{alias.lower()}/v1.joblib",
                               "metadata_path": f"universal/{alias.lower()}/metadata_v1.json",
                               "serving_artifact_id": f"{alias}-a1", "checksum": "c" * 64} for alias in aliases}}


def test_variant_serving_scores_ordinary_shares_and_leaves_every_etf_unscored(monkeypatch):
    meta = _variant_meta()
    monkeypatch.setattr(batch_prediction, "_load_feature_artifact", lambda alias, **kw: (_SumModel(), meta))
    etf, share = _ctx(1, "00878"), _ctx(2, "2330")
    batch_prediction._apply_variant_challenger_predictions([etf, share], _pool(ALIAS), {ALIAS: "active"})
    assert set(share.rank_scores) == {ALIAS} and share.model_errors == []
    expected = batch_prediction._align_latest_features(share, meta, ALIAS)
    assert share.raw_scores[ALIAS] == pytest.approx(float(_SumModel().predict(expected)[0]))
    assert etf.rank_scores == {} and etf.model_errors == [f"{ALIAS}: variant_challenger_row_excluded:etf"]


def test_a_family_artifact_is_never_served_as_the_variant(monkeypatch):
    meta = {**_variant_meta(), "variant_challenger": {}}
    monkeypatch.setattr(batch_prediction, "_load_feature_artifact", lambda alias, **kw: (_SumModel(), meta))
    ctx = _ctx(3, "2330")
    batch_prediction._apply_variant_challenger_predictions([ctx], _pool(ALIAS), {ALIAS: "active"})
    assert ctx.rank_scores == {} and ctx.model_errors == [f"{ALIAS}: variant_challenger_serving_artifact_mismatch"]
    # The market path never picks the variant up, and the variant path never scores a market alias.
    monkeypatch.setattr(batch_prediction, "_load_feature_artifact", lambda *a, **k: pytest.fail("loaded"))
    other = _ctx(4, "2330")
    batch_prediction._apply_variant_challenger_predictions([other], _pool("ExtraTrees_MKT18"), {"ExtraTrees_MKT18": "active"})
    assert other.rank_scores == {} and other.model_errors == []


@pytest.fixture
def credit_blocks():
    days = [str(d)[:10] for d in sessions(140)]
    train_blocks, train_days = _blocks(days, end=days[129])
    serve_blocks, _ = _blocks(days)
    train_days = [str(d)[:10] for d in train_days]
    return ({**train_blocks, "us_credit": credit_block(train_days)}, train_days,
            {**serve_blocks, "us_credit": credit_block(days)}, days)


def test_et_mkt18_serving_row_equals_the_training_row(credit_blocks):
    train_blocks, train_days, serve_blocks, _days = credit_blocks
    rng = np.random.default_rng(1)
    X = rng.normal(size=(len(train_days) * 2, len(FEATURES131)))
    dates = np.repeat(train_days, 2)
    identity, meta = _artifact_meta("ExtraTrees_MKT18", train_blocks, train_days)
    trained, names, _receipt = mc.apply_block(X, dates, list(FEATURES131), identity["conditioner"])
    assert len(names) == 147 and names[-2:] == ["us_hy_proxy_chg_5d", "us_hy_proxy_chg_20d"]
    conditioner = release.serving_conditioner("ExtraTrees_MKT18", serve_blocks)
    for day in (train_days[-1], train_days[5], train_days[70]):  # day 5: no 20d history yet (nullable NaN)
        for row_index in np.flatnonzero(dates == day):
            served = release.serving_row(X[row_index], list(FEATURES131), day, conditioner, meta)
            np.testing.assert_array_equal(served.reshape(-1), trained[row_index])
    from services.active8_release_model_profiles import market_challenger_metadata_blocker
    assert market_challenger_metadata_blocker("ExtraTrees_MKT18", meta) is None


def test_a_missing_credit_sidecar_leaves_et_mkt18_without_any_score_for_the_day(monkeypatch, credit_blocks):
    """The daily capture writes the HY sidecar softly (training_us_credit_capture.write_us_credit_capture_soft):
    a failed Yahoo fetch leaves no receipt, build_blocks records the us_credit block's error, and every symbol
    gets the alias's error. The other market aliases still score."""
    train_blocks, train_days, serve_blocks, days = credit_blocks
    broken = {**serve_blocks, "us_credit": {"error": "NotFound:No such object: <bucket>/x/training_us_credit.json"}}
    monkeypatch.setattr(release, "serving_blocks", lambda views, bucket_factory: broken)
    metas = {alias: _artifact_meta(alias, train_blocks, train_days)[1] for alias in ("ExtraTrees_MKT18", "ExtraTrees_MKT16")}
    monkeypatch.setattr(batch_prediction, "_load_feature_artifact", lambda alias, **kw: (_SumModel(), metas[alias]))
    token = r33_prep_rows.PREP_VIEWS.set({None: {"signal_date": days[-1]}})
    try:
        contexts = [_ctx(5, "2330"), _ctx(6, "2317")]
        aliases = ("ExtraTrees_MKT16", "ExtraTrees_MKT18")
        batch_prediction._apply_market_challenger_predictions(contexts, _pool(*aliases), dict.fromkeys(aliases, "active"))
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)
    for ctx in contexts:
        assert set(ctx.rank_scores) == {"ExtraTrees_MKT16"}
        assert ctx.model_errors == ["ExtraTrees_MKT18: market_conditioner_block_unavailable:us_credit:"
                                    "NotFound:No such object: <bucket>/x/training_us_credit.json"]
    # The controller's day rule for a roster member with no score on any pool row (Wei 10/30, m-d).
    from services.r33_serving_inputs import coverage_log, require_full_day_coverage
    rank_pool = {"signal_date": days[-1], "screener_run_id": "r", "uninformative_models": [],
                 "coverage": {"pool_rows": 2, "pool_scored_rows": 2, "unscored": {},
                              "by_model": {"ExtraTrees_MKT16": 2, "ExtraTrees_MKT18": 0}}}
    level, _message, meta = coverage_log(rank_pool, row_errors={})
    assert level == "error" and meta["models_fully_missing"] == ["ExtraTrees_MKT18"] and meta["day_aborted"]
    with pytest.raises(RuntimeError, match="r33_model_missing_for_day:ExtraTrees_MKT18"):
        require_full_day_coverage(meta)


def test_full_fit_registers_the_alias_with_its_variant_block_and_drops_etf_rows(monkeypatch):
    """A release-style (non-fold) run: the artifact is the alias's, its metadata carries the variant block the
    registry and serving check, and the fit saw no ETF row."""
    from app import universal_training as ut
    from tests.test_research_data_arms import Bucket, _panel
    bucket, raw = Bucket(), io.BytesIO()
    np.savez(raw, **_panel(), missingness_rates=np.zeros(131))
    bucket.values["universal/prep/feature_names.json"] = json.dumps(list(FEATURES131)).encode()
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", raw.getvalue())])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    request = ut.UniversalTrainRequest(
        feature_semantic_version=FEATURE131_SEMANTIC, batch_count=1, models_filter=["LightGBM"], skip_feature_pool=True,
        feature_release_mode="approved_full131_v1", gcs_prefix="universal", skip_weekly_backup=True,
        output_model_version="v1", disable_stale_prep_guard=True, enable_model_cpcv=False)
    ident = variants.identity({"oof_model_alias": ALIAS}, release=True)
    result = ut.train_universal_from_gcs(request, variant_challenger=ident)
    assert set(result["artifact_registrations"]) == {ALIAS}
    registration = result["artifact_registrations"][ALIAS]
    meta = registration["metadata"]
    assert meta["model_name"] == ALIAS and meta["variant_challenger"]["data_transform"] == "exclude_etf"
    assert variants.release_result(ALIAS, result)["registration"] is registration
    from services.active8_release_model_profiles import market_challenger_metadata_blocker
    assert market_challenger_metadata_blocker(ALIAS, meta) is None
    receipt = result["variant_challenger"]
    assert receipt["rows_in"] == len(_panel()["X"]) and receipt["rows_out"] == receipt["rows_in"] - receipt["rows_dropped"]
    assert "lightgbm_noetf" in registration["gcs_path"].lower()
