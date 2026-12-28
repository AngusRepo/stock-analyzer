"""N13: a servable market-conditioner challenger full-fits, registers and serves under its alias.

Training/serving parity is the risk this file pins: serving rebuilds the arm row with the same
build_blocks + apply_block the trainer ran, from the serving prep's own sealed captures."""
import hashlib
import json
import math
import sys
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "ml-controller") not in sys.path:
    sys.path.append(str(ROOT / "ml-controller"))

from app import market_conditioner as mc
from app import market_conditioner_release as release
from app.alpha_model_roster import R33_CHALLENGER_BASE, R33_CHALLENGER_MODELS, R33_MARKET_CHALLENGER_MODELS
from app.formal_feature_contract import FEATURES131
from tests.test_market_conditioner import history_block
from tests.test_market_conditioner_extra import capture, sessions


@pytest.fixture(autouse=True)
def small_market(monkeypatch):
    monkeypatch.setattr(mc, "BULL_MIN_ELIGIBLE", 20)  # 98 fixture stocks stand in for ~1000


def _blocks(days, end=None):
    """Blocks of one sealed capture truncated at `end` (history synthetic, capture_extra real)."""
    bucket, prep, cut = capture(n=len(days), end=end)
    return {"history": history_block(cut), "capture_extra": mc.build_extra_block(bucket, prep)}, cut


def _identity(alias, blocks):
    family, arm = R33_CHALLENGER_BASE[alias]
    conditioner, reason = mc.conditioner_for_arm(arm, blocks)
    assert reason is None
    return {"model": family, "alias": alias, "arm": arm, "conditioner": conditioner, "release": True}


def _artifact_meta(alias, blocks, days):
    """What a challenger full-fit writes: apply_block on the training panel, receipt in metadata."""
    identity = _identity(alias, blocks)
    X = np.zeros((len(days), len(FEATURES131)), dtype=np.float32)
    _out, names, receipt = mc.apply_block(X, np.asarray(days), list(FEATURES131), identity["conditioner"])
    meta = {"model_name": alias, "feature_names": names,
            "market_conditioner": release.artifact_conditioner_metadata({**identity, "receipt": receipt})}
    return identity, meta


def test_the_market_aliases_are_the_fold_slots_and_their_base_families():
    # Wei 2026-12-06: the walk-forward trains exactly the allow-listed market aliases (no OOF-only slot left).
    aliases = {name: slot["payload_config"]["oof_model_alias"] for name, slot in mc.LIFECYCLE_SLOTS.items()}
    assert set(aliases.values()) == set(R33_MARKET_CHALLENGER_MODELS) and len(aliases) == len(R33_MARKET_CHALLENGER_MODELS)
    assert not hasattr(mc, "OOF_ONLY_ARMS")
    for alias in R33_MARKET_CHALLENGER_MODELS:
        family, arm = release.challenger_base(alias)
        assert mc.oof_alias(family, arm) == alias and release.RELEASE_FUNCTIONS[family]
    # Data variants are servable challengers but have no market_conditioner arm slot.
    assert set(R33_CHALLENGER_MODELS) - set(R33_MARKET_CHALLENGER_MODELS) == {
        "LightGBM_NOETF", "LightGBM_NOTECH", "LightGBM_CHIPFUND", "LightGBM_H20", "MASTER_RESID3",
        "LightGBM_NOTECH_MKT16O", "LightGBM_CHIPFUND_MKT16O", "LightGBM_H20_MKT16O",
        "ModernNCA_MKT16O", "MASTER_MKT16O", "MASTER_RESID3_MKT16O", "LightGBM_NOETF_CRASH",
    }
    for name in ("LightGBM", "TabM", "GNN", "LightGBM_MKT1", "lightgbm_mkt0", "LightGBM_MKT18", "TabM_MKT18",
                 "LightGBM_MKT9", "LightGBM_MKT16", "TabM_MKT0", "TabM_MKT16", "LightGBM_NOETF"):
        with pytest.raises(ValueError, match="market_challenger_not_servable"):
            release.challenger_base(name)


def test_arm_feature_counts_match_the_contract_and_the_controller_profiles():
    from services.active8_release_model_profiles import MARKET_CONDITIONER_ARM_FEATURE_COUNTS
    # The controller pins the servable arms only (mkt18 since Wei 12/06: ExtraTrees_MKT18).
    servable = {R33_CHALLENGER_BASE[alias][1] for alias in R33_MARKET_CHALLENGER_MODELS}
    contract = {arm: spec for arm, spec in mc.load_contract()["arms"].items() if arm in servable}
    assert set(contract) == set(mc.ARMS)
    assert MARKET_CONDITIONER_ARM_FEATURE_COUNTS == {arm: int(spec["feature_count"]) for arm, spec in contract.items()}
    assert {arm: len(mc.arm_feature_names(arm)) for arm in contract} == MARKET_CONDITIONER_ARM_FEATURE_COUNTS


def test_release_identity_and_artifact_metadata_bind_the_arm():
    blocks, days = _blocks(sessions(130))
    with pytest.raises(ValueError, match="arm_mismatch"):
        release.release_identity("ExtraTrees_MKT9", {"arm": "mkt16"})
    identity, meta = _artifact_meta("ExtraTrees_MKT16", blocks, days)
    block = meta["market_conditioner"]
    assert block["alias"] == "ExtraTrees_MKT16" and block["base_model"] == "ExtraTrees" and block["arm"] == "mkt16"
    assert block["feature_names"] == mc.arm_feature_names("mkt16") and block["release_mode"] == mc.RELEASE_MODE
    with pytest.raises(ValueError, match="receipt_invalid"):
        release.artifact_conditioner_metadata({**identity, "receipt": {**block["receipt"], "arm": "mkt9"}})
    from services.active8_release_model_profiles import market_challenger_metadata_blocker
    assert market_challenger_metadata_blocker("ExtraTrees_MKT16", meta) is None
    assert market_challenger_metadata_blocker("ExtraTrees_MKT9", meta) == "identity"
    assert market_challenger_metadata_blocker("ExtraTrees_MKT16", {**meta, "feature_names": list(FEATURES131)}) == "feature_names"


def test_tree_release_request_is_the_tree_group_narrowed_to_the_base_family():
    tree_payload = {"models_filter": ["LightGBM", "ExtraTrees"], "tree_models": ["LightGBM", "ExtraTrees"],
                    "feature_release_mode": "approved_full131_v1", "output_model_version": "v1",
                    "train_start": "a", "test_end": "b", "window_id": 3, "release_training_contract": {"c": 1}}
    model_payload = {"market_conditioner_arm": "mkt9", "oof_model_alias": "ExtraTrees_MKT9"}
    request = release.tree_release_request(tree_payload, "ExtraTrees_MKT9", model_payload)
    assert request["models_filter"] == ["ExtraTrees"] and request["tree_models"] == ["ExtraTrees"]
    assert request["feature_release_mode"] == mc.RELEASE_MODE and request["skip_feature_pool"] is True
    assert request["output_model_version"] == "v1" and request["release_training_contract"] == {"c": 1}
    assert not {"train_start", "test_end", "window_id"} & set(request)
    assert tree_payload["models_filter"] == ["LightGBM", "ExtraTrees"]  # the group payload is not mutated


def test_release_children_route_each_alias_to_its_function_or_its_block_error():
    blocks, _days = _blocks(sessions(130))
    blocks = {**blocks, "capture_extra": {"error": "ValueError:breadth"}}
    children = release.release_children(
        ["LightGBM_MKT0", "TabM_MKT9", "ExtraTrees_MKT16"], blocks=blocks,
        tree_payload={"models_filter": ["LightGBM"], "output_model_version": "v1"},
        artifact_payload=lambda alias: {"output_model_version": "v1", "for": alias},
        model_payload=lambda alias: {"oof_model_alias": alias})
    assert children["LightGBM_MKT0"]["function"] == release.TREE_RELEASE_FUNCTION
    assert children["LightGBM_MKT0"]["payload"]["models_filter"] == ["LightGBM"]
    assert children["LightGBM_MKT0"]["payload"]["market_conditioner"]["arm"] == "mkt0"
    assert children["TabM_MKT9"] == {"function": release.TABM_RELEASE_FUNCTION, "payload": {
        "output_model_version": "v1", "for": "TabM_MKT9", "oof_model_alias": "TabM_MKT9",
        "market_conditioner": children["TabM_MKT9"]["payload"]["market_conditioner"]}}
    assert children["ExtraTrees_MKT16"]["error"].startswith("market_conditioner_block_unavailable:capture_extra")


class _ManifestBucket:
    def __init__(self, raw):
        self.raw = raw

    def blob(self, _name):
        raw = self.raw

        class Blob:
            def download_as_text(self):
                return raw
        return Blob()


def _manifest(**extra):
    body = {"price_capture": {"capture_id": "c"}, "institutional_capture": {"capture_id": "c"},
            "global_capture": {"history_sha256": "h" * 64}, **extra}
    checksum = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
    return {**body, "manifest_checksum": checksum}, checksum


def test_release_prep_manifest_is_the_snapshot_bound_manifest():
    manifest, checksum = _manifest()
    bucket = _ManifestBucket(json.dumps(manifest))
    assert release.release_prep_manifest(bucket, {"manifest_path": "p/prep/manifest.json",
                                                  "manifest_checksum": checksum}) == manifest
    with pytest.raises(ValueError, match="checksum_mismatch"):
        release.release_prep_manifest(bucket, {"manifest_path": "p", "manifest_checksum": "0" * 64})
    with pytest.raises(ValueError, match="binding_missing"):
        release.release_prep_manifest(bucket, {})
    bare, bare_checksum = _manifest()
    bare.pop("institutional_capture")
    bare["manifest_checksum"] = hashlib.sha256(json.dumps(
        {k: v for k, v in bare.items() if k != "manifest_checksum"}, sort_keys=True).encode()).hexdigest()
    with pytest.raises(ValueError, match="capture_missing"):
        release.release_prep_manifest(_ManifestBucket(json.dumps(bare)),
                                      {"manifest_path": "p", "manifest_checksum": bare["manifest_checksum"]})


def test_release_result_takes_the_alias_registration_only():
    blocks, days = _blocks(sessions(130))
    _identity_, meta = _artifact_meta("LightGBM_MKT0", blocks, days)
    tree = {"artifact_registrations": {"LightGBM_MKT0": {"status": "registered", "metadata": meta}}}
    assert release.release_result("LightGBM_MKT0", tree)["registration"]["metadata"] is meta
    tabm_meta = {**meta, "model_name": "TabM_MKT9", "market_conditioner": {**meta["market_conditioner"], "alias": "TabM_MKT9"}}
    tabm = {"model": "TabM_MKT9", "artifact_path": "universal/tabm_mkt9/v1.pt", "version": "v1",
            "metadata_path": "m", "checksum": "sha256:" + "a" * 64, "metadata": tabm_meta}
    assert release.release_result("TabM_MKT9", tabm)["registration"]["gcs_path"] == "universal/tabm_mkt9/v1.pt"
    family_named = {"artifact_registrations": {"LightGBM": {"status": "registered", "metadata": {**meta, "model_name": "LightGBM"}}}}
    assert release.release_result("LightGBM_MKT0", family_named)["error"] == "market_challenger_release_artifact_missing"
    assert release.release_result("LightGBM_MKT0", {"error": "boom"}) == {"model": "LightGBM_MKT0", "error": "boom"}
    # The orchestrator re-checks what a release child returned: the same registration, not an error.
    child = {**release.release_result("LightGBM_MKT0", tree), "training_input_cache": {"status": "hit"}}
    assert release.release_result("LightGBM_MKT0", child) == {"model": "LightGBM_MKT0",
                                                              "registration": tree["artifact_registrations"]["LightGBM_MKT0"]}
    assert release.release_result("ExtraTrees_MKT16", child)["error"] == "market_challenger_release_artifact_missing"


# ---- training/serving parity ---------------------------------------------------------------------

@pytest.mark.parametrize("alias", ["LightGBM_MKT0", "ExtraTrees_MKT9", "TabM_MKT9", "ExtraTrees_MKT16"])
def test_serving_row_equals_the_training_row_across_captures(alias):
    """The full-fit capture ends at the release cutoff; the serving capture is a later one. The row
    serving builds for a stock on day T equals the row apply_block gave the trainer for (stock, T)."""
    all_days = sessions(140)
    train_blocks, train_days = _blocks(all_days, end=all_days[129])
    serve_blocks, _ = _blocks(all_days)
    rng = np.random.default_rng(1)
    X = rng.normal(size=(len(train_days) * 3, len(FEATURES131)))
    dates = np.repeat(train_days, 3)
    identity, meta = _artifact_meta(alias, train_blocks, train_days)
    trained, names, _receipt = mc.apply_block(X, dates, list(FEATURES131), identity["conditioner"])
    conditioner = release.serving_conditioner(alias, serve_blocks)
    for day in (train_days[-1], train_days[-7], train_days[70]):
        for row_index in np.flatnonzero(dates == day):
            served = release.serving_row(X[row_index], list(FEATURES131), day, conditioner, meta)
            np.testing.assert_array_equal(served.reshape(-1), trained[row_index])
    assert names == meta["feature_names"]


def test_serving_capture_that_starts_later_gives_the_same_late_values():
    """A serving capture need not share the training capture's start: every derivation is windowed
    (ADL 5, foreign 5, bull 60 sessions), so values after the longest window agree."""
    import tests.test_market_conditioner_extra as extra
    rng = np.random.default_rng(9)
    days = sessions(150)
    symbols = [str(2001 + j) for j in range(25)]
    close = 30 * np.exp(np.cumsum(rng.normal(0, 0.03, size=(150, 25)), axis=0))
    foreign = rng.normal(0, 1e6, size=close.shape)
    counts = {d: {"advance": int(a), "decline": int(b), "flat": 50, "limit_down": 1}
              for d, a, b in zip(days, rng.integers(200, 700, 150), rng.integers(200, 700, 150))}
    full = (mc.breadth_columns(counts), mc.bull_alignment(days, symbols, close), mc.foreign_columns(days, close, foreign))
    for start in (1, 17, 40):
        later = (mc.breadth_columns({d: counts[d] for d in days[start:]}),
                 mc.bull_alignment(days[start:], symbols, close[start:]),
                 mc.foreign_columns(days[start:], close[start:], foreign[start:]))
        for whole, part in zip(full, later):
            for day in days[start + mc.BULL_SESSIONS:]:
                assert part[day] == whole[day]
    assert extra.EXTRA  # same seven columns the extra-block tests seal


def test_serving_row_keeps_nullable_nan_and_rejects_any_other_gap():
    all_days = sessions(130)
    blocks, days = _blocks(all_days)
    identity, meta = _artifact_meta("ExtraTrees_MKT16", blocks, days)
    conditioner = release.serving_conditioner("ExtraTrees_MKT16", blocks)
    warm = release.serving_row(np.zeros(len(FEATURES131)), list(FEATURES131), days[3], conditioner, meta).reshape(-1)
    names = meta["feature_names"]
    assert math.isnan(warm[names.index("bull_alignment_pct")])  # warm-up NaN is a training value
    assert release.nullable_columns("mkt16") == {"bull_alignment_pct", "adl_value", "adl_trend_numeric",
                                                "foreign_consecutive_sell", "foreign_net_5d_market"}
    x = np.zeros(len(FEATURES131))
    x[5] = np.nan  # a FEATURES131 column (mkt16 drops none): never a training value under R33
    with pytest.raises(ValueError, match="r33_feature_input_non_finite"):
        release.serving_row(x, list(FEATURES131), days[-1], conditioner, meta)
    with pytest.raises(ValueError, match="dates_uncovered"):
        release.serving_row(np.zeros(len(FEATURES131)), list(FEATURES131), "2027-01-01", conditioner, meta)


def test_serving_row_fails_closed_on_an_artifact_that_is_not_this_arm():
    blocks, days = _blocks(sessions(130))
    _identity_, meta = _artifact_meta("TabM_MKT9", blocks, days)
    with pytest.raises(ValueError, match="artifact_arm_mismatch"):
        release.serving_row(np.zeros(131), list(FEATURES131), days[-1],
                            release.serving_conditioner("ExtraTrees_MKT16", blocks), meta)
    with pytest.raises(ValueError, match="feature_names_mismatch"):
        release.serving_row(np.zeros(131), list(FEATURES131), days[-1], release.serving_conditioner("TabM_MKT9", blocks),
                            {**meta, "feature_names": list(FEATURES131)})
    with pytest.raises(ValueError, match="serving_base_columns_missing:count=1"):
        release.serving_row(np.zeros(130), list(FEATURES131)[1:], days[-1],
                            release.serving_conditioner("TabM_MKT9", blocks), meta)
    with pytest.raises(ValueError, match="serving_row_names_mismatch"):
        release.serving_row(np.zeros(132), list(FEATURES131), days[-1],
                            release.serving_conditioner("TabM_MKT9", blocks), meta)


def test_serving_row_takes_the_formal131_columns_of_a_wider_prep_row_by_name():
    """The serving prep row may be formal137 (app.features.FEATURE_COLS): the trainer's base is the
    FEATURES131 columns, taken by name in FEATURES131 order, whatever the row's order or extras."""
    from app.features import FEATURE_COLS
    blocks, days = _blocks(sessions(130))
    _identity_, meta = _artifact_meta("ExtraTrees_MKT9", blocks, days)
    conditioner = release.serving_conditioner("ExtraTrees_MKT9", blocks)
    rng = np.random.default_rng(3)
    base = rng.normal(size=len(FEATURES131))
    expected = release.serving_row(base, list(FEATURES131), days[-1], conditioner, meta)
    wide_names = list(reversed([*FEATURE_COLS, *(n for n in FEATURES131 if n not in FEATURE_COLS)]))
    lookup = dict(zip(FEATURES131, base))
    wide = np.asarray([lookup.get(name, 99.0) for name in wide_names])
    np.testing.assert_array_equal(release.serving_row(wide, wide_names, days[-1], conditioner, meta), expected)


def test_serving_blocks_are_built_once_per_prep_receipt(monkeypatch):
    calls = []
    monkeypatch.setattr(release, "build_blocks", lambda bucket, capture: calls.append(capture) or {"history": {}})
    monkeypatch.setattr(release, "_BLOCKS_CACHE", {})
    capture_ = {key: {"capture_id": "c"} for key in release.CAPTURE_KEYS}
    views = {None: {"receipt_checksum": "r1", "market_capture": capture_, "signal_date": "2026-11-27"}}
    for _ in range(3):
        release.serving_blocks(views, bucket_factory=lambda: "bucket")
    release.serving_blocks({None: {**views[None], "receipt_checksum": "r2"}}, bucket_factory=lambda: "bucket")
    assert len(calls) == 2
    with pytest.raises(ValueError, match="serving_capture_missing"):
        release.serving_blocks({None: {"receipt_checksum": "r3", "market_capture": {}}}, bucket_factory=lambda: "b")
    with pytest.raises(ValueError, match="serving_view_missing"):
        release.serving_blocks({}, bucket_factory=lambda: "b")


# ---- outer-OOF promotion evidence ----------------------------------------------------------------

def _window(wid, *, challenger=True, base=True, coverage=0.95):
    row = {"window_id": wid, "model_metrics": {}, "challenger_metrics": {}}
    if base:
        row["model_metrics"]["ExtraTrees"] = {"status": "ready", "oof_artifact": f"w{wid}/et.npz", "coverage": coverage,
                                              "coverage_gate_semantics": "coverage_mean", "coverage_mode": "panel"}
    if challenger:
        row["challenger_metrics"]["et_mkt9"] = {"status": "ready", "oof_artifact": f"w{wid}/et_mkt9.npz", "oos_ic": 0.05}
    return row


def _date_ics(path):
    rows = 120 if "mkt9" in path else 150
    return [{"rank_ic": 0.04 + 0.001 * i, "test_rows": rows} for i in range(20)]


def _fake_evidence(**kw):
    return {"model": kw["model"], "family": kw["family"], "folds": len(kw["fold_metrics"]), "decision": "PASS",
            "passed": True, "failed_gates": [], "fold_metrics": kw["fold_metrics"], "method": kw["method"], "stage": kw["stage"]}


def test_challenger_evidence_is_the_alias_own_oof_with_base_scaled_coverage():
    evidence = release.challenger_promotion_evidence([_window(i) for i in range(5)], _date_ics, _fake_evidence)
    assert list(evidence) == ["ExtraTrees_MKT9"]
    alias = evidence["ExtraTrees_MKT9"]
    assert alias["family"] == "tree" and alias["challenger_base"] == "ExtraTrees" and alias["folds"] == 5
    assert alias["method"] == "outer_purged_walk_forward_rank_ic" and alias["stage"] == "promotion"
    fold = alias["fold_metrics"][0]
    assert fold["test_rows"] == 2400 and fold["coverage"] == pytest.approx(0.95 * 120 / 150)
    assert fold["oos_ic"] == pytest.approx(sum(0.04 + 0.001 * i for i in range(20)) / 20)


def test_a_challenger_gap_fold_fails_only_that_challenger():
    windows = [_window(i) for i in range(4)] + [_window(4, challenger=False)]
    windows[1]["challenger_metrics"]["et_mkt9"]["status"] = "failed"
    windows[2]["model_metrics"]["ExtraTrees"]["status"] = "failed"

    def date_ics(path):
        if path == "w3/et_mkt9.npz":
            raise OSError("gone")
        return _date_ics(path)
    alias = release.challenger_promotion_evidence(windows, date_ics, _fake_evidence)["ExtraTrees_MKT9"]
    assert alias["decision"] == "FAIL" and alias["passed"] is False and "oof_fold_artifact_contract" in alias["failed_gates"]
    assert alias["artifact_contract_gap_folds"] == ["w1:challenger_fold_not_ready", "w2:base_fold_not_ready",
                                                    "w3:oof_artifact_unreadable:OSError", "w4:challenger_fold_not_ready"]
    assert release.challenger_promotion_evidence([{"window_id": 0, "model_metrics": {}}], _date_ics, _fake_evidence) == {}


def test_challenger_evidence_reads_the_walk_forward_slot_key_not_the_alias():
    """modal_app writes challenger_metrics[slot] (et_mkt9); an alias-keyed row is not the producer's."""
    aliased = [_window(i, challenger=False) for i in range(5)]
    for window in aliased:
        window["challenger_metrics"]["ExtraTrees_MKT9"] = {"status": "ready", "oof_artifact": "x", "oos_ic": 0.1}
    assert release.challenger_promotion_evidence(aliased, _date_ics, _fake_evidence) == {}
    assert release._slot_of("TabM_MKT9") == "tabm_mkt9" and release._alias_of("lgbm_mkt0") == "LightGBM_MKT0"
    from app.alpha_model_roster import R33_CHALLENGER_SLOTS
    from app.variant_challengers import LIFECYCLE_SLOTS as VARIANT_SLOTS
    assert {**{slot: release._alias_of(slot) for slot in mc.LIFECYCLE_SLOTS},
            **{slot: spec["payload_config"]["oof_model_alias"] for slot, spec in VARIANT_SLOTS.items()}} == R33_CHALLENGER_SLOTS
    assert release._slot_of("ExtraTrees_MKT18") == "et_mkt18" and release._slot_of("LightGBM_NOETF") == "lgbm_noetf"


def test_challenger_evidence_with_the_real_builder_uses_the_base_family_policy():
    from app.model_validation import build_model_cpcv_evidence
    from app.model_validation_policy import MODEL_FAMILY_BY_NAME
    assert {alias: MODEL_FAMILY_BY_NAME[alias] for alias in R33_CHALLENGER_MODELS} == {
        alias: MODEL_FAMILY_BY_NAME[R33_CHALLENGER_BASE[alias][0]] for alias in R33_CHALLENGER_MODELS}
    alias = release.challenger_promotion_evidence([_window(i) for i in range(6)], _date_ics,
                                                  build_model_cpcv_evidence)["ExtraTrees_MKT9"]
    family = build_model_cpcv_evidence(model="ExtraTrees", fold_metrics=alias["fold_metrics"],
                                       stage="promotion", method="outer_purged_walk_forward_rank_ic")
    assert alias["schema_version"] == "model-cpcv-evidence-v1" and alias["folds"] == 6 and alias["family"] == "tree"
    assert alias["policy"] == family["policy"]
    assert {key: alias[key] for key in ("decision", "failed_gates", "coverage_mean")} == {
        key: family[key] for key in ("decision", "failed_gates", "coverage_mean")}


def test_master_and_master_resid3_precheck_uses_full_prep_to_signal_date_max_and_early_report(monkeypatch):
    """Wei 2026-12-20 AQ2: MASTER & MASTER_RESID3 N13 precheck MUST validate the full prep range
    [signal_date_min, signal_date_max] (NOT ExtraTrees_MKT16's shorter [start, through]) and expose
    a pre-trigger mkt16 coverage early report."""
    import copy
    from tests.test_market_conditioner_extra import sessions
    from tests.test_market_conditioner_official_flow import _official_fixture

    monkeypatch.setattr(mc, "BULL_MIN_ELIGIBLE", 20)
    all_sessions = sessions(150)
    blocks, cut = _blocks(all_sessions)
    off_bucket, off_prep, _am_sha, _net_sha = _official_fixture(list(cut))
    blocks = {**blocks, "official_flow": mc.build_official_flow_block(off_bucket, off_prep)}
    prep_days = list(cut[-60:])
    through = prep_days[-6]  # 5 sessions before signal_date_max (mirrors full-fit maturity tail)
    prep = {
        "manifest_checksum": "a" * 64,
        "signal_date_min": prep_days[0],
        "signal_date_max": prep_days[-1],
        "dates": len(prep_days),
    }

    # 1. Full coverage -> ExtraTrees_MKT16, MASTER, MASTER_RESID3 all pass; early report says ok
    ok_res = release.precheck_from_blocks(
        blocks, prep, through=through, sessions=prep_days,
        aliases=["ExtraTrees_MKT16", "MASTER", "MASTER_RESID3"],
    )
    assert ok_res == {"ExtraTrees_MKT16": None, "MASTER": None, "MASTER_RESID3": None}
    ok_report = release.build_mkt16_coverage_early_report(blocks, prep, sessions=prep_days)
    assert ok_report["schema_version"] == release.MKT16_EARLY_REPORT_SCHEMA
    assert ok_report["master_would_fail_closed"] is False
    assert ok_report["master_reason"] is None and ok_report["master_resid3_reason"] is None
    assert all(b["ok"] is True and b["missing_sessions_count"] == 0 for b in ok_report["blocks"].values())

    # 2. Strip tail sessions (through, signal_date_max] from `history` block and re-seal sha256:
    # ExtraTrees_MKT16 MUST STILL PASS ([start, through] intact), while MASTER & MASTER_RESID3 MUST FAIL!
    gapped = copy.deepcopy(blocks)
    hist_vals = {d: v for d, v in gapped["history"]["values"].items() if str(d)[:10] <= through}
    gapped["history"]["values"] = hist_vals
    gapped["history"]["block_sha256"] = mc._block_sha(gapped["history"]["columns"], hist_vals)

    gap_res = release.precheck_from_blocks(
        gapped, prep, through=through, sessions=prep_days,
        aliases=["ExtraTrees_MKT16", "MASTER", "MASTER_RESID3"],
    )
    assert gap_res["ExtraTrees_MKT16"] is None
    assert gap_res["MASTER"] is not None and gap_res["MASTER"].startswith("market_challenger_precheck_dates_uncovered:history:")
    assert gap_res["MASTER_RESID3"] is not None and gap_res["MASTER_RESID3"].startswith("market_challenger_precheck_dates_uncovered:history:")

    gap_report = release.build_mkt16_coverage_early_report(gapped, prep, sessions=prep_days)
    assert gap_report["master_would_fail_closed"] is True
    assert gap_report["master_reason"] == gap_res["MASTER"]
    assert gap_report["blocks"]["history"]["ok"] is False
    assert gap_report["blocks"]["history"]["missing_sessions_count"] == 5
    assert gap_report["blocks"]["history"]["missing_sessions_sample"] == prep_days[-5:]


def test_r33_master_mkt16_report_cli_warns_and_exits_2_on_tail_gap_without_gcs_writes(monkeypatch, capsys):
    """PR #736 r2 F1: standalone read-only CLI tools/r33_master_mkt16_report.py must report
    master_would_fail_closed=True, emit WARN to stderr, exit 2 on trailing mkt16 gap,
    exit 0 on full coverage, exit 1 on unavailable error, and NEVER write any GCS object."""
    import copy
    import hashlib
    import importlib.util
    import json
    from pathlib import Path
    from tests.test_market_conditioner_extra import sessions
    from tests.test_market_conditioner_official_flow import _official_fixture

    cli_path = Path(__file__).resolve().parents[2] / "tools" / "r33_master_mkt16_report.py"
    spec = importlib.util.spec_from_file_location("r33_master_mkt16_report", cli_path)
    cli = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(cli)

    monkeypatch.setattr(mc, "BULL_MIN_ELIGIBLE", 20)
    all_sessions = sessions(150)
    blocks, cut = _blocks(all_sessions)
    off_bucket, off_prep, _am_sha, _net_sha = _official_fixture(list(cut))
    blocks = {**blocks, "official_flow": mc.build_official_flow_block(off_bucket, off_prep)}
    prep_days = list(cut[-60:])
    through = prep_days[-6]

    unsigned_manifest = {
        "signal_date_min": prep_days[0],
        "signal_date_max": prep_days[-1],
        "dates": len(prep_days),
        "price_capture": {
            "capture_id": "px-1",
            "capture_manifest_path": "p/m.json",
            "capture_manifest_sha256": "1" * 64,
            "checksums": {"close": "2" * 64},
        },
        "institutional_capture": {
            "capture_manifest_path": "i/m.json",
            "checksums": {"foreign_net": "3" * 64},
        },
        "global_capture": {
            "breadth_manifest_sha256": "4" * 64,
        },
    }
    checksum = hashlib.sha256(json.dumps(unsigned_manifest, sort_keys=True).encode("utf-8")).hexdigest()
    manifest = {**unsigned_manifest, "manifest_checksum": checksum}
    manifest_text = json.dumps(manifest)

    writes: list[str] = []

    class _ReadOnlyBlob:
        def __init__(self, name: str):
            self.name = name

        def download_as_text(self) -> str:
            if self.name == "universal/canonical_prep/p1/manifest.json":
                return manifest_text
            raise FileNotFoundError(self.name)

        def download_as_bytes(self) -> bytes:
            return self.download_as_text().encode("utf-8")

        def upload_from_string(self, *args, **kwargs):
            writes.append(f"upload_from_string:{self.name}")
            raise AssertionError("read-only CLI must never write to GCS")

        def upload_from_filename(self, *args, **kwargs):
            writes.append(f"upload_from_filename:{self.name}")
            raise AssertionError("read-only CLI must never write to GCS")

        def delete(self, *args, **kwargs):
            writes.append(f"delete:{self.name}")
            raise AssertionError("read-only CLI must never delete from GCS")

    class _ReadOnlyBucket:
        name = "test-readonly-bucket"

        def blob(self, path: str) -> _ReadOnlyBlob:
            return _ReadOnlyBlob(path)

    # 1. Full coverage -> exit 0, master_would_fail_closed=False, no stderr WARN, zero GCS writes
    ok_builders = {k: (lambda b, p, _v=v: _v) for k, v in blocks.items()}
    rc_ok = cli.main(
        ["--prep-prefix", "universal/canonical_prep/p1", "--manifest-checksum", checksum, "--bucket", "test-readonly-bucket"],
        bucket_factory=lambda _name: _ReadOnlyBucket(),
        block_builders=ok_builders,
        sessions_fn=lambda _b, _p: prep_days,
    )
    out_ok = capsys.readouterr()
    assert rc_ok == 0
    assert json.loads(out_ok.out)["master_would_fail_closed"] is False
    assert "WARN" not in out_ok.err
    assert writes == []

    # 2. Trailing mkt16 gap -> exit 2, master_would_fail_closed=True, WARN on stderr, zero GCS writes
    gapped = copy.deepcopy(blocks)
    hist_vals = {d: v for d, v in gapped["history"]["values"].items() if str(d)[:10] <= through}
    gapped["history"]["values"] = hist_vals
    gapped["history"]["block_sha256"] = mc._block_sha(gapped["history"]["columns"], hist_vals)
    gap_builders = {k: (lambda b, p, _v=v: _v) for k, v in gapped.items()}
    rc_gap = cli.main(
        ["--prep-prefix", "universal/canonical_prep/p1/manifest.json", "--manifest-checksum", checksum, "--bucket", "test-readonly-bucket"],
        bucket_factory=lambda _name: _ReadOnlyBucket(),
        block_builders=gap_builders,
        sessions_fn=lambda _b, _p: prep_days,
    )
    out_gap = capsys.readouterr()
    assert rc_gap == 2
    payload_gap = json.loads(out_gap.out)
    assert payload_gap["status"] == "gap_detected"
    assert payload_gap["master_would_fail_closed"] is True
    assert payload_gap["master_reason"].startswith("market_challenger_precheck_dates_uncovered:history:")
    assert "WARN" in out_gap.err and "master_would_fail_closed=true" in out_gap.err
    assert writes == []

    # 3. Transient transport error -> exit 1, status=unavailable, master_would_fail_closed=True, WARN on stderr
    def _boom(_b, _p):
        raise RuntimeError("gcs_timeout")

    rc_err = cli.main(
        ["--prep-prefix", "universal/canonical_prep/p1", "--manifest-checksum", checksum, "--bucket", "test-readonly-bucket"],
        bucket_factory=lambda _name: _ReadOnlyBucket(),
        block_builders={"history": _boom, "capture_extra": _boom, "us_credit": _boom},
        sessions_fn=lambda _b, _p: prep_days,
    )
    out_err = capsys.readouterr()
    assert rc_err == 1
    payload_err = json.loads(out_err.out)
    assert payload_err["status"] == "unavailable"
    assert payload_err["master_would_fail_closed"] is True
    assert "WARN" in out_err.err
    assert writes == []
