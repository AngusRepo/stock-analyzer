"""T7 & Q-C tests for r33_probability_table pava_tie_rule propagation and backward compatibility."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import numpy as np
import pytest

from services import r33_crossfit_serving as serving
from services import r33_probability_table as prob
from services.r33_calibration_job import MIN_BLOCK_DAYS, fit_calibration, pool_score_table
from services.r33_ensemble import KIND as R33_ENSEMBLE_KIND
from services.r33_isotonic_calibration import checksum, pava


def _load_fixture_gen():
    path = Path(__file__).resolve().parent / "fixtures" / "generate_r33_pava_sequential_v0_fixture.py"
    spec = importlib.util.spec_from_file_location("r33_pava_seq_v0_fixture_gen", path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


gen = _load_fixture_gen()

NET_COST = 0.0037125


def _serving_for_tie_oof(*, tie_rule: str | None) -> tuple[dict, dict]:
    oof = gen.build_tie_bug_oof()
    source = fit_calibration(
        oof=oof, pool_by_date=gen.POOL, round_trip_cost=gen.ROUND_TRIP_COST,
        min_block_weight=MIN_BLOCK_DAYS, models=gen.MODELS, inputs=dict(gen.INPUTS),
        tie_rule=tie_rule,
    )
    table = pool_score_table(oof, gen.POOL, models=gen.MODELS)
    srv = serving.build_serving_table(source=source, oof=oof, pool_by_date=gen.POOL)
    return table, srv


def _indicator_tie_bug_table(base_table: dict) -> dict:
    """Copy of pool table whose binary indicator (excess > NET_COST) triggers sequential tie merging:
      - tier 0 (low score): 2 hits / 4 rows -> mean 0.50
      - tier 1 (mid score): [miss, miss, hit, hit, hit] equivalent (first 1 miss < 0.50, then 3 hits -> net 0.75)
        -> sequential merges tier 0 with the early miss before seeing the hits; aggregate keeps 3 blocks.
      - tier 2 (high score): 4 hits / 4 rows -> mean 1.00
    """
    excess = base_table["excess"].copy()
    hi, lo = NET_COST + 0.01, NET_COST - 0.01
    day_pattern = np.array([hi, hi, lo, lo, lo, hi, hi, hi, hi, hi, hi, hi], dtype=float)
    for rows in base_table["day_rows"].values():
        excess[rows] = day_pattern
    return dict(base_table, excess=excess)


def _ensemble(srv: dict) -> dict:
    return {
        "kind": R33_ENSEMBLE_KIND,
        "model_order": list(srv["model_order"]),
        "variant": srv["variant"],
        "serving_calibration": srv,
        "source_bundle": {"path": "r33/monthly_candidates/c-tie/bundle.json"},
    }


def test_t7_probability_table_records_and_uses_serving_table_tie_rule():
    """T7: probability table inherits pava_tie_rule from serving table (aggregate_v1 vs sequential_v0)."""
    table_v1, srv_v1 = _serving_for_tie_oof(tie_rule=None)
    table_v1 = _indicator_tie_bug_table(table_v1)
    assert srv_v1["inputs"]["pava_tie_rule"] == "aggregate_v1"
    payload_v1 = prob.fit_probability_table(table=table_v1, serving_table=srv_v1, round_trip_cost=NET_COST)
    assert payload_v1["pava_tie_rule"] == "aggregate_v1"

    # Legacy serving table (no pava_tie_rule in inputs) -> probability table uses sequential_v0.
    table_v0, srv_v0 = _serving_for_tie_oof(tie_rule="sequential_v0")
    table_v0 = _indicator_tie_bug_table(table_v0)
    assert "pava_tie_rule" not in srv_v0["inputs"]
    payload_v0 = prob.fit_probability_table(table=table_v0, serving_table=srv_v0, round_trip_cost=NET_COST)
    assert payload_v0["pava_tie_rule"] == "sequential_v0"

    # Blocks match direct pava with the respective tie_rule, and differ between v0 and v1 on tie-bug data.
    rows = np.concatenate([table_v1["day_rows"][d] for d in sorted(table_v1["day_rows"])])
    ind = (table_v1["excess"][rows] > NET_COST).astype(float)
    exp_v1 = pava(table_v1["score"][rows], ind, table_v1["weight"][rows], min_block_weight=1.0, tie_rule="aggregate_v1")
    exp_v0 = pava(table_v0["score"][rows], ind, table_v0["weight"][rows], min_block_weight=1.0, tie_rule="sequential_v0")
    assert [b["probability"] for b in payload_v1["blocks"]] == [b["mean_excess"] for b in exp_v1]
    assert [b["probability"] for b in payload_v0["blocks"]] == [b["mean_excess"] for b in exp_v0]
    assert len(payload_v1["blocks"]) == 3 and len(payload_v0["blocks"]) == 2


def test_t7_invalid_pava_tie_rule_rejected_in_fit_validate_and_loader():
    """T7: invalid pava_tie_rule fails validate_probability_table and yields NULL in load_for_ensemble."""
    table, srv = _serving_for_tie_oof(tie_rule=None)
    bad_srv = json.loads(json.dumps(srv))
    bad_srv["inputs"]["pava_tie_rule"] = "bogus_rule"
    with pytest.raises(ValueError, match="r33_calibration_pava_tie_rule_unknown"):
        prob.fit_probability_table(table=table, serving_table=bad_srv, round_trip_cost=NET_COST)

    payload = prob.fit_probability_table(table=table, serving_table=srv, round_trip_cost=NET_COST)
    body = {k: v for k, v in payload.items() if k != "payload_checksum"}
    body["pava_tie_rule"] = "bogus_rule"
    resigned_bad = dict(body, payload_checksum=checksum(body))
    with pytest.raises(ValueError, match="r33_calibration_pava_tie_rule_unknown"):
        prob.validate_probability_table(resigned_bad)

    # load_for_ensemble catches the validation error and returns None (direction_accuracy stays NULL).
    loaded = prob.load_for_ensemble(
        _ensemble(srv),
        read_bytes=lambda _path: prob.table_bytes(resigned_bad),
        current_cost=lambda: NET_COST,
    )
    assert loaded is None


def test_qc_legacy_probability_table_without_pava_tie_rule_still_loads():
    """Q-C: an already-sealed legacy probability table lacking pava_tie_rule stays readable by serving."""
    table, srv = _serving_for_tie_oof(tie_rule="sequential_v0")
    payload = prob.fit_probability_table(table=table, serving_table=srv, round_trip_cost=NET_COST)
    # Strip pava_tie_rule and re-sign to simulate a pre-change sealed probability table.
    legacy_body = {k: v for k, v in payload.items() if k not in ("payload_checksum", "pava_tie_rule")}
    legacy_payload = dict(legacy_body, payload_checksum=checksum(legacy_body))
    assert "pava_tie_rule" not in legacy_payload
    assert prob.validate_probability_table(legacy_payload) is legacy_payload

    loaded = prob.load_for_ensemble(
        _ensemble(srv),
        read_bytes=lambda _path: prob.table_bytes(legacy_payload),
        current_cost=lambda: NET_COST,
    )
    assert loaded == legacy_payload


# --- Card #413 S1: checksum-bound probability table paths & CLI output ---


def test_s1_two_serving_checksums_in_same_cohort_get_distinct_paths_and_readers():
    table_v1, srv_v1 = _serving_for_tie_oof(tie_rule=None)
    table_v0, srv_v0 = _serving_for_tie_oof(tie_rule="sequential_v0")
    assert srv_v1["payload_checksum"] != srv_v0["payload_checksum"]

    ens_v1 = _ensemble(srv_v1)
    ens_v0 = _ensemble(srv_v0)
    path_v1 = prob.table_path(ens_v1)
    path_v0 = prob.table_path(ens_v0)

    assert path_v1 == prob.table_path_for(
        "r33/monthly_candidates/c-tie/bundle.json", srv_v1["payload_checksum"]
    )
    assert path_v0 == prob.table_path_for(
        "r33/monthly_candidates/c-tie/bundle.json", srv_v0["payload_checksum"]
    )
    assert path_v1 != path_v0
    assert path_v1 == f"r33/monthly_candidates/c-tie/probability_above_cost_table.{srv_v1['payload_checksum']}.json"

    payload_v1 = prob.fit_probability_table(table=table_v1, serving_table=srv_v1, round_trip_cost=NET_COST)
    payload_v0 = prob.fit_probability_table(table=table_v0, serving_table=srv_v0, round_trip_cost=NET_COST)
    blobs = {
        path_v1: prob.table_bytes(payload_v1),
        path_v0: prob.table_bytes(payload_v0),
        # Old fixed path must never be read.
        "r33/monthly_candidates/c-tie/probability_above_cost_table.json": b"{\"stale\":true}",
    }
    reads: list[str] = []

    def read_bytes(path: str):
        reads.append(path)
        return blobs.get(path)

    loaded_v1 = prob.load_for_ensemble(ens_v1, read_bytes=read_bytes, current_cost=lambda: NET_COST)
    loaded_v0 = prob.load_for_ensemble(ens_v0, read_bytes=read_bytes, current_cost=lambda: NET_COST)
    assert loaded_v1 == payload_v1
    assert loaded_v0 == payload_v0
    assert reads == [path_v1, path_v0]


@pytest.mark.parametrize(
    "bundle_path,serving_checksum",
    [
        (None, "a" * 64),
        ("", "a" * 64),
        ("r33/monthly_candidates/c1/other.json", "a" * 64),
        ("bundle.json", "a" * 64),
        ("r33/monthly_candidates/c1/bundle.json", None),
        ("r33/monthly_candidates/c1/bundle.json", ""),
        ("r33/monthly_candidates/c1/bundle.json", "a" * 63),
        ("r33/monthly_candidates/c1/bundle.json", "A" * 64),
        ("r33/monthly_candidates/c1/bundle.json", "g" * 64),
    ],
)
def test_s1_invalid_bundle_path_or_serving_checksum_raises_and_loader_returns_none(bundle_path, serving_checksum):
    with pytest.raises(ValueError, match="r33_probability_table_bundle_path_missing"):
        prob.table_path_for(bundle_path, serving_checksum)

    _, srv = _serving_for_tie_oof(tie_rule=None)
    ens = _ensemble(srv)
    ens["source_bundle"] = {"path": bundle_path}
    ens["serving_calibration"] = {**srv, "payload_checksum": serving_checksum}
    with pytest.raises(ValueError, match="r33_probability_table_bundle_path_missing"):
        prob.table_path(ens)

    called = []
    assert prob.load_for_ensemble(
        ens,
        read_bytes=lambda p: called.append(p) or b"{}",
        current_cost=lambda: NET_COST,
    ) is None
    assert called == []


def test_s1_cli_main_outputs_checksum_bound_object_path(monkeypatch, tmp_path, capsys):
    import sys
    import types

    table, srv = _serving_for_tie_oof(tie_rule=None)
    srv_file = tmp_path / "serving.json"
    out_file = tmp_path / "prob.json"
    srv_file.write_bytes(serving.table_bytes(srv))
    bundle_path = "r33/monthly_candidates/c-tie/bundle.json"

    class FakeBlob:
        def download_as_bytes(self):
            return json.dumps({"cohort_id": "c-tie"}).encode("utf-8")

    class FakeBucket:
        def blob(self, _name):
            return FakeBlob()

    class FakeClient:
        def bucket(self, _name):
            return FakeBucket()

    source = {
        "payload_checksum": srv["inputs"]["source_calibration_checksum"],
        "model_order": list(srv["model_order"]),
        "variant": srv["variant"],
    }
    monkeypatch.setitem(sys.modules, "google.cloud.storage", types.SimpleNamespace(Client=FakeClient))
    import google.cloud
    monkeypatch.setattr(google.cloud, "storage", sys.modules["google.cloud.storage"], raising=False)
    monkeypatch.setattr(serving, "load_bundle_inputs", lambda bundle, *, bucket, ops_query: (source, "oof", "pool"))
    from services import d1_domain_client, r33_calibration_job
    monkeypatch.setattr(d1_domain_client, "client_proxy_for_domain", lambda _d: types.SimpleNamespace(query=lambda *a: []))
    monkeypatch.setattr(r33_calibration_job, "pool_score_table", lambda oof, pool, *, models, variant: table)
    monkeypatch.setattr(prob, "current_round_trip_cost", lambda: NET_COST)

    rc = prob.main(["--bundle", bundle_path, "--serving-table", str(srv_file), "--out", str(out_file)])
    assert rc == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["object_path"] == prob.table_path_for(bundle_path, srv["payload_checksum"])
    assert json.loads(out_file.read_text())["payload_checksum"] == summary["payload_checksum"]


def test_s2_prepare_probability_table_returns_error_when_serving_table_not_from_bundle(monkeypatch):
    """S2 (kills M12): mismatched source_calibration_checksum yields error entry without calling fit."""
    _, srv = _serving_for_tie_oof(tie_rule=None)
    foreign_source = {
        "payload_checksum": "0" * 64,
        "model_order": list(srv["model_order"]),
        "variant": srv["variant"],
    }
    assert foreign_source["payload_checksum"] != srv["inputs"]["source_calibration_checksum"]
    monkeypatch.setattr(serving, "load_bundle_inputs", lambda bundle, *, bucket, ops_query: (foreign_source, "oof", "pool"))
    monkeypatch.setattr(
        prob,
        "fit_probability_table",
        lambda **kw: (_ for _ in ()).throw(AssertionError("fit_probability_table must not run")),
    )

    result = prob.prepare_probability_table(
        bundle={"cohort_id": "c-tie"},
        bundle_path="r33/monthly_candidates/c-tie/bundle.json",
        serving_table=srv,
        bucket=object(),
        ops_query=lambda *a: [],
        current_cost=lambda: NET_COST,
    )
    assert result == {"error": "r33_probability_serving_table_not_from_bundle"}
    assert "payload" not in result


def test_s3_purged_heldout_enforces_horizon_purge_gap():
    """S3 (kills M13): training days within horizon of held-out day must be excluded."""
    # 6 consecutive trading days with horizon=5:
    # - d0 (idx 0) can train ONLY on d5 (|5-0|=5 >= 5); d1..d4 are purged.
    # - d1..d4 have NO training days >= 5 away -> remain NaN (not scored).
    # - d5 (idx 5) can train ONLY on d0.
    scores, indicator, weight = [], [], []
    day_rows, cal_idx = {}, {}
    for idx in range(6):
        day = f"2026-10-{idx + 1:02d}"
        start = len(scores)
        scores.extend([0.1, 0.5, 0.9])
        # d0 & d5 are 0.0; interior days d1..d4 are 1.0 -> any purge leakage contaminates d0/d5.
        val = 0.0 if idx in (0, 5) else 1.0
        indicator.extend([val, val, val])
        weight.extend([1.0 / 3] * 3)
        day_rows[day] = np.arange(start, start + 3)
        cal_idx[day] = idx

    table = {
        "score": np.array(scores, dtype=float),
        "weight": np.array(weight, dtype=float),
        "day_rows": day_rows,
        "calendar_index": cal_idx,
        "horizon": 5,
    }
    ind = np.array(indicator, dtype=float)
    out, stats = prob._purged_heldout(table, ind, min_block_weight=1.0, tie_rule="aggregate_v1")

    assert stats["days"] == 2
    assert np.allclose(out[day_rows["2026-10-01"]], 0.0)
    assert np.allclose(out[day_rows["2026-10-06"]], 0.0)
    for mid in ("2026-10-02", "2026-10-03", "2026-10-04", "2026-10-05"):
        assert np.isnan(out[day_rows[mid]]).all()
    assert stats["brier"] == pytest.approx(0.0)
