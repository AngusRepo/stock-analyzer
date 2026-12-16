"""C28-11 research A/B arms (ml-service app.research_arms) cannot reach R33 selection.

Their fold OOF lives under research_ab/<cohort>/ and is never named by the manifest, so the challenger
reader, the candidate OOF every R33 consumer reads and the roster selection receipt are the same with
those objects in the bucket or not; and a research alias written into windows[].challenger_metrics or
passed as a candidate fails closed instead of being read."""
import hashlib
import io
import json

import numpy as np
import polars as pl
import pytest

from app import research_arms
from services import r33_roster_selection as sel
from services.alpha_model_roster import (R33_CANDIDATE_MODELS, R33_CHALLENGER_SLOTS, R33_SLOT_ORDER,
                                         r33_slot_order)
from test_r33_roster_selection import _cohort


class Bucket:
    """Read-only fake that records every object read."""

    def __init__(self, store):
        self.store, self.reads = store, []

    def blob(self, name):
        bucket = self

        class Blob:
            def download_as_bytes(self):
                bucket.reads.append(name)
                return bucket.store[name]
        return Blob()


def _npz(meta, n=4, offset=0.0):
    buf = io.BytesIO()
    np.savez(buf, metadata=np.array(json.dumps(meta)), dates=np.array(["2026-09-01"] * n),
             symbols=np.array([f"{1000 + i}" for i in range(n)]), raw_scores=np.arange(n, dtype=float) + offset,
             targets=np.arange(n, dtype=float) / 100)
    return buf.getvalue()


def _manifest(raw):
    return {"cohort_id": "c1", "manifest_checksum": "m" * 64,
            "windows": [{"window_id": 0, "test_range": ["2026-09-01", "2026-09-30"],
                         "challenger_metrics": {"lgbm_mkt0": {"status": "ready", "oof_artifact": "a/lgbm_mkt0.npz",
                                                              "artifact_checksum": hashlib.sha256(raw).hexdigest()}}}]}


def _research_objects():
    """What the research runner writes for cohort c1: arm fold OOF, receipts, run and report."""
    out = {}
    for alias, arm in research_arms.RESEARCH_ARMS.items():
        prefix = research_arms.cohort_prefix("c1")
        out[f"{prefix}/oof/c1/w0/{alias.lower()}.npz"] = _npz(
            {"cohort_id": "c1", "fold_id": "w0", "model_name": alias}, offset=5.0)
        out[f"{prefix}/receipts/{alias}/w0.json"] = json.dumps({"status": "ready"}).encode()
    out[f"{research_arms.cohort_prefix('c1')}/report_modal.json"] = b"{}"
    return out


def _family():
    return pl.DataFrame({"prediction_date": ["2026-09-01"] * 4, "symbol": [f"{1000 + i}" for i in range(4)],
                         "market_segment": ["TWSE"] * 4, "model_name": ["LightGBM"] * 4,
                         "raw_score": [0.1, 0.2, 0.3, 0.4], "target_return": [0.01, 0.02, 0.03, 0.04],
                         "label_known_date": ["2026-09-08"] * 4, "fold_id": ["w0"] * 4,
                         "entry_limit_up": [False] * 4})


def test_research_objects_in_the_bucket_change_no_challenger_or_candidate_oof():
    raw = _npz({"cohort_id": "c1", "fold_id": "w0", "model_name": "LightGBM_MKT0"})
    manifest = _manifest(raw)
    clean = Bucket({"a/lgbm_mkt0.npz": raw})
    noisy = Bucket({"a/lgbm_mkt0.npz": raw, **_research_objects()})
    assert sel.load_challenger_oof(manifest, bucket=clean) == sel.load_challenger_oof(manifest, bucket=noisy)
    frame_a, att_a, counts_a = sel.candidate_oof(manifest, bucket=clean, family=_family())
    frame_b, att_b, counts_b = sel.candidate_oof(manifest, bucket=noisy, family=_family())
    keys = ["model_name", "prediction_date", "symbol"]  # challenger_frame's join does not keep row order
    assert frame_a.sort(keys).equals(frame_b.sort(keys)) and att_a == att_b and counts_a == counts_b
    assert set(frame_b["model_name"].to_list()) == {"LightGBM", "LightGBM_MKT0"}
    assert not any(name.startswith(research_arms.RESEARCH_PREFIX) for name in noisy.reads)


@pytest.mark.parametrize("alias", sorted(research_arms.RESEARCH_ARMS))
def test_a_research_alias_in_challenger_metrics_fails_closed(alias):
    for slot in (alias, alias.lower()):
        manifest = {"cohort_id": "c1", "windows": [{"window_id": 0, "challenger_metrics": {
            slot: {"status": "ready", "oof_artifact": f"research_ab/c1/oof/c1/w0/{alias.lower()}.npz"}}}]}
        with pytest.raises(ValueError, match=f"r33_challenger_slot_unknown:{slot}"):
            sel.load_challenger_oof(manifest, bucket=Bucket({}))


def test_no_research_alias_is_an_r33_slot_or_candidate():
    aliases = set(research_arms.RESEARCH_ARMS)
    names = {n.lower() for n in (*R33_SLOT_ORDER, *R33_CANDIDATE_MODELS, *R33_CHALLENGER_SLOTS,
                                 *R33_CHALLENGER_SLOTS.values())}
    assert not {a.lower() for a in aliases} & names
    for alias in aliases:
        with pytest.raises(ValueError, match="alpha_roster_r33_unknown_model"):
            r33_slot_order([*R33_CANDIDATE_MODELS, alias])


def test_selection_refuses_a_research_alias_as_a_candidate():
    """S reads only the candidate OOF frame (unchanged above) and the R33 candidates; a research alias
    cannot be one, so it can never be selected, full-fit or bundled."""
    oof, att, pool = _cohort()
    with pytest.raises(ValueError, match="alpha_roster_r33_unknown_model"):
        sel.select_roster(oof=oof, pool_by_date=pool, attestations=att,
                          candidates=[*R33_CANDIDATE_MODELS, "GNN_LEAKY"], round_trip_cost=0.00585,
                          seed=sel.selection_seed("m" * 64), serving=None)


def test_monthly_dispatch_switch_is_on_by_default_and_reaches_the_payload_only_when_set(monkeypatch):
    import inspect
    from routers import walk_forward
    for name in ("R33_RESEARCH_ARMS_DISABLED", "R33_RESEARCH_ARMS", "R33_RESEARCH_ARMS_DEADLINE_UTC"):
        monkeypatch.delenv(name, raising=False)
    assert walk_forward._r33_research_arm_options() == {}
    req = walk_forward.WalkForwardRequest(start_date="a", end_date="b")
    assert (req.research_arms, req.research_arms_disabled, req.research_arms_deadline_utc) == (None, False, None)
    monkeypatch.setenv("R33_RESEARCH_ARMS", "GNN_LEAKY, TabM_SCALEMAD")
    monkeypatch.setenv("R33_RESEARCH_ARMS_DEADLINE_UTC", "2026-12-07T04:00:00+00:00")
    assert walk_forward._r33_research_arm_options() == {
        "research_arms": ["GNN_LEAKY", "TabM_SCALEMAD"], "research_arms_deadline_utc": "2026-12-07T04:00:00+00:00"}
    monkeypatch.setenv("R33_RESEARCH_ARMS_DISABLED", "1")
    assert walk_forward._r33_research_arm_options() == {"research_arms_disabled": True}
    source = inspect.getsource(walk_forward)
    assert '**({"research_arms_disabled": True} if req.research_arms_disabled else {})' in source
    # The env switch is read where the shared orchestrator payload is built, so it covers Modal
    # spawn, Colab external requests, the monthly lifecycle, and direct /walk_forward/run alike;
    # explicit request fields come after it and win.
    payload_block = source[source.index("orchestrator_payload = {"):]
    payload_block = payload_block[:payload_block.index("\n    }")]
    assert payload_block.index("**_r33_research_arm_options(),") < payload_block.index(
        '**({"research_arms_disabled": True} if req.research_arms_disabled else {})')
    assert "spawn_walk_forward_orchestrator(orchestrator_payload)" in source


# ------------------------------------------------------------------------------------------------ report
def _arm_store(oof, *, alias="TabM_SCALEMAD", base="TabM", noise=0.01, outside=None):
    from services import r33_research_ab as rab
    rng = np.random.default_rng(3)
    family = oof.filter(pl.col("model_name") == base)
    prefix = rab.cohort_prefix("c1")
    store = {f"{prefix}/run.json": json.dumps({"arms": [alias]}).encode()}
    for fold in sorted(family["fold_id"].unique().to_list()):
        part = family.filter(pl.col("fold_id") == fold)
        buf = io.BytesIO()
        np.savez(buf, metadata=np.array(json.dumps({"cohort_id": "c1", "fold_id": fold, "model_name": alias})),
                 dates=part["prediction_date"].to_numpy().astype(str), symbols=part["symbol"].to_numpy().astype(str),
                 raw_scores=part["target_return"].to_numpy() + rng.normal(0, noise, part.height),
                 targets=part["target_return"].to_numpy())
        raw = buf.getvalue()
        path = f"{prefix}/oof/c1/{fold}/{alias.lower()}.npz"
        if fold == "w1" and outside:
            path = outside
        store[path] = raw
        store[f"{prefix}/receipts/{alias.lower()}/{fold}.json"] = json.dumps(
            {"status": "ready", "oof_artifact": path, "artifact_checksum": hashlib.sha256(raw).hexdigest(),
             "base_model": base, "compare_to": base}).encode()
    return store


class ExistsBucket(Bucket):
    def blob(self, name):
        blob = super().blob(name)
        blob.exists = lambda: name in self.store
        return blob


def test_controller_report_scores_arm_and_family_with_the_oof_check_metrics():
    from services import r33_research_ab as rab
    oof, _, pool = _cohort()
    manifest = {"cohort_id": "c1", "manifest_checksum": "m", "windows": [{"window_id": i} for i in range(4)]}
    bucket = ExistsBucket(_arm_store(oof))
    report = rab.build_report(manifest=manifest, bucket=bucket, family_oof=oof, pool_by_date=pool,
                              round_trip_cost=0.00585)
    arm = report["arms"]["TabM_SCALEMAD"]
    assert report["report_only"] and arm["status"] == "scored" and arm["ready_folds"] == 4
    assert arm["common_rows"] == oof.filter(pl.col("model_name") == "TabM").height
    for side in ("base", "arm"):
        assert {"daily_ic", "isotonic_top", "crossfit_above_cost", "net_of_cost", "ties", "pool_days"} <= set(arm[side])
    # The arm here is the label plus small noise: a far higher IC than the family's.
    assert arm["arm"]["daily_ic"]["mean"] > arm["base"]["daily_ic"]["mean"]
    assert arm["paired"]["ic_diff_mean"] > 0 and arm["paired"]["ic_diff_hac90"][0] > 0
    assert not any(name.startswith("r33/") for name in bucket.reads)


def test_controller_report_refuses_an_artifact_outside_the_research_prefix():
    from services import r33_research_ab as rab
    oof, _, pool = _cohort()
    manifest = {"cohort_id": "c1", "windows": [{"window_id": i} for i in range(4)]}
    bucket = ExistsBucket(_arm_store(oof, outside="universal/oof/c1/w1/tabm.npz"))
    arm = rab.build_report(manifest=manifest, bucket=bucket, family_oof=oof, pool_by_date=pool,
                           round_trip_cost=0.00585)["arms"]["TabM_SCALEMAD"]
    assert arm["folds"]["w1"] == {"status": "refused", "error": "oof_artifact_outside_research_prefix"}
    assert arm["ready_folds"] == 3 and arm["status"] == "failed" and arm["failed_folds"] == ["w1"]


@pytest.mark.parametrize("gap", ["oof_object", "receipt", "corrupt"])
def test_controller_report_fails_an_arm_whose_research_oof_is_missing(gap):
    """A fold without a readable research_ab OOF (object gone behind a ready receipt, no receipt at all, or
    bytes that are no npz) fails the arm and the report; it is never scored as a complete arm."""
    from services import r33_research_ab as rab
    oof, _, pool = _cohort()
    manifest = {"cohort_id": "c1", "windows": [{"window_id": i} for i in range(4)]}
    store = _arm_store(oof)
    prefix = rab.cohort_prefix("c1")
    if gap == "oof_object":
        del store[f"{prefix}/oof/c1/w2/tabm_scalemad.npz"]
    elif gap == "receipt":
        del store[f"{prefix}/receipts/tabm_scalemad/w2.json"]
    else:
        store[f"{prefix}/oof/c1/w2/tabm_scalemad.npz"] = b"not an npz"
        receipt = json.loads(store[f"{prefix}/receipts/tabm_scalemad/w2.json"])
        receipt["artifact_checksum"] = hashlib.sha256(b"not an npz").hexdigest()
        store[f"{prefix}/receipts/tabm_scalemad/w2.json"] = json.dumps(receipt).encode()
    report = rab.build_report(manifest=manifest, bucket=ExistsBucket(store), family_oof=oof, pool_by_date=pool,
                              round_trip_cost=0.00585)
    arm = report["arms"]["TabM_SCALEMAD"]
    assert arm["status"] == "failed" and arm["failed_folds"] == ["w2"] and arm["ready_folds"] == 3
    assert arm["folds"]["w2"]["status"] == ("missing" if gap == "receipt" else "failed")
    assert report["status"] == "failed" and report["failed_arms"] == ["TabM_SCALEMAD"]


def test_controller_report_is_complete_only_when_every_arm_fold_is_read():
    from services import r33_research_ab as rab
    oof, _, pool = _cohort()
    manifest = {"cohort_id": "c1", "windows": [{"window_id": i} for i in range(4)]}
    report = rab.build_report(manifest=manifest, bucket=ExistsBucket(_arm_store(oof)), family_oof=oof,
                              pool_by_date=pool, round_trip_cost=0.00585)
    assert report["status"] == "complete" and report["failed_arms"] == []
    empty = rab.build_report(manifest=manifest, bucket=ExistsBucket({}), family_oof=oof, pool_by_date=pool,
                             round_trip_cost=0.00585)
    assert empty["status"] == "failed" and empty["error"] == "no_research_arms"
    no_receipt = rab.build_report(manifest=manifest, bucket=ExistsBucket({}), family_oof=oof, pool_by_date=pool,
                                  round_trip_cost=0.00585, aliases=["TabM_SCALEMAD"])
    assert no_receipt["arms"]["TabM_SCALEMAD"]["status"] == "failed" and no_receipt["status"] == "failed"
