"""Pass, fail, and mutation fixture tests for Modal ephemeral loader (F1), G-C2/D7 (F2 & S1), G-C3 (S3), and report.py (F3)."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import importlib.util
import inspect
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from typing import Any

import numpy as np
import pytest

from scripts.r33_colab.poller.auth_store import derive_run_key
from scripts.r33_colab.rehearsal import (
    check_gb1,
    check_gb2,
    check_gb3_gc4,
    check_gb4_gb5,
    check_gb6,
    check_gc2_d7,
    check_gc3,
    gb6_upload_wrapper,
    modal_container_worker,
    modal_ephemeral_loader,
    report,
)
from scripts.r33_colab.rehearsal.common import (
    EVIDENCE_INFERRED,
    EVIDENCE_VERIFIED,
    GateRow,
    build_gate_report,
    load_c4_fakes,
    write_gate_report,
)
from scripts.r33_colab.rehearsal.modal_ephemeral_loader import (
    BUDGET_CAP_704_USD,
    BUDGET_CAP_726_USD,
    CPU_FUNCTION_NAME,
    D7_DEC29_NEW_ALIASES,
    D7_REQUIRED_NEW_ALIASES,
    GPU_FUNCTION_NAME,
    V3_REQUIRED_ALIASES,
    BudgetCapExceededError,
    UnknownModelTypeError,
    _load_serving_in_modal_container,
    _load_serving_in_modal_cpu,
    _load_serving_in_modal_gpu,
    compute_modal_cost_usd,
    resolve_model_type_spec,
    resolve_verified_image_id,
    run_ephemeral_modal_load,
)
from scripts.r33_colab.rehearsal.report import (
    DEFAULT_EXPECTED_GATES,
    FULL_FIT_GROUP_GATES,
    OOF_GROUP_GATES,
)
from scripts.r33_colab.rehearsal.tests.conftest import (
    DEFAULT_TEST_COHORT_ID,
    DEFAULT_TEST_D7_RUN_KEY,
    DEFAULT_TEST_FF_RUN_KEY,
    DEFAULT_TEST_OOF_RUN_KEY,
    DEFAULT_TEST_RUN_KEY,
    REPO_ROOT,
    all_controller_blockers_merged,
    build_gc2_d7_fixture,
    build_real_model_metadata,
    build_rehearsal_oof_dir,
    build_shadow_b_runs_root,
    live_head_sha,
    make_forward_json_payload,
)
from scripts.r33_colab.verify_publish import cli as verify_publish_cli


# ---------------------------------------------------------------------------
# Fake Modal harness that ACTUALLY EXECUTES the registered container function!
# ---------------------------------------------------------------------------


class _FakeModalImage:
    def __init__(self, image_id: str) -> None:
        self.image_id = image_id
        self.envs: dict[str, str] = {}
        self.dirs: list[tuple[str, str]] = []

    def env(self, mapping: dict[str, str]) -> "_FakeModalImage":
        self.envs.update(mapping)
        return self

    def add_local_dir(self, local_path: str, *, remote_path: str) -> "_FakeModalImage":
        self.dirs.append((local_path, remote_path))
        return self


class _FakeModalApp:
    def __init__(
        self,
        name: str,
        *,
        execute_real_fn: bool = True,
        override_return: dict[str, Any] | None = None,
        extra_billed_cost_usd: float | None = None,
    ) -> None:
        self.name = name
        self.execute_real_fn = execute_real_fn
        self.override_return = override_return
        self.extra_billed_cost_usd = extra_billed_cost_usd
        self.run_entered = 0
        self.registered_fn_names: list[str] = []
        self.remote_calls: list[dict[str, Any]] = []

    def deploy(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("modal App.deploy() MUST NEVER be called by ephemeral loader")

    @contextmanager
    def run(self):
        self.run_entered += 1
        yield

    def function(self, **kwargs: Any):
        app = self

        def _decorator(fn):
            fn_name = str(kwargs.get("name") or fn.__name__)
            if fn_name in app.registered_fn_names:
                raise RuntimeError(f"function name collision: {fn_name}")
            app.registered_fn_names.append(fn_name)

            class _RemoteHandle:
                def remote(self_inner, payload: dict[str, Any]) -> dict[str, Any]:
                    app.remote_calls.append({"fn_name": fn_name, "fn_kwargs": kwargs, "payload": payload})
                    if app.override_return is not None:
                        return dict(app.override_return)
                    if app.execute_real_fn:
                        res = fn(payload)
                        if app.extra_billed_cost_usd is not None:
                            res["billed_cost_usd"] = app.extra_billed_cost_usd
                        return res
                    raise AssertionError("execute_real_fn=False without override_return")

            return _RemoteHandle()

        return _decorator


class _FakeModalModule:
    def __init__(
        self,
        *,
        execute_real_fn: bool = True,
        override_return: dict[str, Any] | None = None,
        extra_billed_cost_usd: float | None = None,
    ) -> None:
        self.execute_real_fn = execute_real_fn
        self.override_return = override_return
        self.extra_billed_cost_usd = extra_billed_cost_usd
        self.apps: list[_FakeModalApp] = []

    class Image:
        @staticmethod
        def from_id(image_id: str) -> _FakeModalImage:
            return _FakeModalImage(image_id)

    def App(self, name: str) -> _FakeModalApp:
        app = _FakeModalApp(
            name,
            execute_real_fn=self.execute_real_fn,
            override_return=self.override_return,
            extra_billed_cost_usd=self.extra_billed_cost_usd,
        )
        self.apps.append(app)
        return app


def _build_real_tiny_artifacts_manifest(
    root: Path,
    *,
    est_cost: float = 0.03,
) -> tuple[Path, np.ndarray, np.ndarray]:
    """Create REAL tiny ExtraTrees (.npz via app.extratrees_npz) artifacts for offline loader tests."""
    from sklearn.ensemble import ExtraTreesRegressor

    from app.extratrees_npz import save_extratrees_npz

    root.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(42)
    n_rows, n_feat_et, n_feat_16o = 12, 5, 145
    x_et = rng.normal(0.0, 1.0, size=(n_rows, n_feat_et)).astype(np.float32)
    y_et = (x_et[:, 0] * 0.7 - x_et[:, 1] * 0.3).astype(np.float64)
    et_model = ExtraTreesRegressor(n_estimators=4, max_depth=3, random_state=42, n_jobs=1)
    et_model.fit(x_et, y_et)
    expected_et_preds = et_model.predict(x_et).astype(np.float64)

    et_bytes = save_extratrees_npz(et_model)
    et_path = root / "artifacts" / "ExtraTrees.npz"
    et_path.parent.mkdir(parents=True, exist_ok=True)
    et_path.write_bytes(et_bytes)
    et_meta = {
        "model_name": "ExtraTrees",
        "version": "v-test",
        "checksum": "sha256:" + hashlib.sha256(et_bytes).hexdigest(),
        "feature_names": [f"f{i}" for i in range(n_feat_et)],
    }
    (root / "artifacts" / "ExtraTrees.meta.json").write_text(json.dumps(et_meta, sort_keys=True), encoding="utf-8")

    # Second real ExtraTrees_MKT16O artifact with 145 features & real `market_conditioner` schema (no fake keys!).
    from app.formal_feature_contract import FEATURES131

    x_16o = rng.normal(0.0, 1.0, size=(n_rows, n_feat_16o)).astype(np.float32)
    y_16o = (x_16o[:, 0] * 0.5 + x_16o[:, -1] * 0.25).astype(np.float64)
    et16_model = ExtraTreesRegressor(n_estimators=3, max_depth=3, random_state=7, n_jobs=1)
    et16_model.fit(x_16o, y_16o)
    expected_16o_preds = et16_model.predict(x_16o).astype(np.float64)

    et16_bytes = save_extratrees_npz(et16_model)
    et16_path = root / "artifacts" / "ExtraTrees_MKT16O.npz"
    et16_path.write_bytes(et16_bytes)
    mkt16o_add = [
        "market_return_1d",
        "market_return_5d",
        "market_bias_20d",
        "us_vix",
        "us_sox_return",
        "us_gspc_return",
        "us_dxy_return",
        "limit_down_count",
        "limit_down_pct",
        "adl_value",
        "adl_trend_numeric",
        "bull_alignment_pct",
        "foreign_net_5d_market_official",
        "foreign_consecutive_sell_official",
    ]
    feat_names_16o = list(FEATURES131) + mkt16o_add
    assert len(feat_names_16o) == 145
    names_16o_sha = hashlib.sha256(
        json.dumps(feat_names_16o, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    from app import serving_resolver

    et16_meta = {
        "model_name": "ExtraTrees_MKT16O",
        "version": "v-test",
        "checksum": "sha256:" + hashlib.sha256(et16_bytes).hexdigest(),
        "target_semantic_version": serving_resolver.LABEL_SCHEMA_VERSION,
        "feature_names": feat_names_16o,
        "market_conditioner": {
            "schema_version": "market-conditioner-artifact-v1",
            "alias": "ExtraTrees_MKT16O",
            "base_model": "ExtraTrees",
            "arm": "mkt16o",
            "release_mode": "market_conditioner_ablation_v1",
            "feature_names": feat_names_16o,
            "receipt": {
                "arm": "mkt16o",
                "feature_names_sha256": names_16o_sha,
            },
        },
    }
    (root / "artifacts" / "ExtraTrees_MKT16O.meta.json").write_text(
        json.dumps(et16_meta, sort_keys=True), encoding="utf-8"
    )

    symbols = [f"{2300 + i:04d}" for i in range(n_rows)]
    manifest = {
        "live_sha": live_head_sha(),
        "cohort_id": "c-loader-test",
        "run_key": DEFAULT_TEST_RUN_KEY,
        "artifacts": {
            "ExtraTrees": {
                "artifact_path": "artifacts/ExtraTrees.npz",
                "metadata_path": "artifacts/ExtraTrees.meta.json",
                "estimated_cost_usd": est_cost,
            },
            "ExtraTrees_MKT16O": {
                "artifact_path": "artifacts/ExtraTrees_MKT16O.npz",
                "metadata_path": "artifacts/ExtraTrees_MKT16O.meta.json",
                "estimated_cost_usd": est_cost,
            },
        },
        "serving_fixture": {
            "as_of": "2026-12-04",
            "symbols": symbols,
            "by_alias": {
                "ExtraTrees": {
                    "symbols": symbols,
                    "feature_names": [f"f{i}" for i in range(n_feat_et)],
                    "features": x_et.tolist(),
                },
                "ExtraTrees_MKT16O": {
                    "symbols": symbols,
                    "feature_names": feat_names_16o,
                    "features": x_16o.tolist(),
                },
            },
        },
    }
    (root / "load_manifest.json").write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    return root, expected_et_preds, expected_16o_preds


# ---------------------------------------------------------------------------
# F1: Modal ephemeral loader — real artifact loading, forward, billing, distinct fn names
# ---------------------------------------------------------------------------


def test_f1_modal_ephemeral_loader_actually_loads_and_forwards_real_artifacts(tmp_path: Path) -> None:
    in_dir, expected_et, expected_16o = _build_real_tiny_artifacts_manifest(
        tmp_path / "loader_real", est_cost=0.40
    )
    out_dir = tmp_path / "loader_out"
    fake_modal = _FakeModalModule(execute_real_fn=True)

    receipt = run_ephemeral_modal_load(
        input_dir=in_dir,
        output_dir=out_dir,
        card_id="704",
        candidates=("ExtraTrees", "ExtraTrees_MKT16O"),
        repo_root=REPO_ROOT,
        modal_module=fake_modal,
    )
    assert receipt["ephemeral_only"] is True
    assert receipt["deployed"] is False
    assert receipt["budget_cap_usd"] == BUDGET_CAP_704_USD == 1.00
    assert len(fake_modal.apps) == 1
    assert fake_modal.apps[0].run_entered == 1
    assert fake_modal.apps[0].registered_fn_names == [CPU_FUNCTION_NAME, GPU_FUNCTION_NAME]
    assert [c["fn_name"] for c in fake_modal.apps[0].remote_calls] == [CPU_FUNCTION_NAME, CPU_FUNCTION_NAME]

    # Verify REAL forward outputs match local model predictions bit-for-bit!
    et_fwd = json.loads((out_dir / "modal_forward" / "ExtraTrees.json").read_text(encoding="utf-8"))
    et16_fwd = json.loads((out_dir / "modal_forward" / "ExtraTrees_MKT16O.json").read_text(encoding="utf-8"))
    np.testing.assert_allclose(et_fwd["raw_scores"], expected_et, rtol=0.0, atol=1e-12)
    np.testing.assert_allclose(et16_fwd["raw_scores"], expected_16o, rtol=0.0, atol=1e-12)

    # Verify V3 invariants were read DIRECTLY from loaded model objects & real market_conditioner schema!
    et_rec = receipt["receipts"]["ExtraTrees"]
    et16_rec = receipt["receipts"]["ExtraTrees_MKT16O"]
    assert et_rec["invariants"]["feature_count"] == 5
    assert et16_rec["invariants"]["feature_count"] == 145
    assert et16_rec["invariants"]["official_flow_block_present"] is True
    assert et16_rec["invariants"]["market_conditioner_arm"] == "mkt16o"
    et16_v3_errs = check_gc2_d7._check_v3_type_invariants(
        modal_ephemeral_loader.resolve_model_type_spec("ExtraTrees_MKT16O"),
        et16_rec,
        expected_image_id=resolve_verified_image_id(repo_root=REPO_ROOT),
    )
    if all_controller_blockers_merged(("ExtraTrees_MKT16O",)):
        assert et16_v3_errs == []
    else:
        assert "controller_metadata_unverified:challenger_not_in_controller_roster:ExtraTrees_MKT16O" in et16_v3_errs
        assert "serving_artifact_unverified:model_not_in_serving_resolver_servable_models:ExtraTrees_MKT16O" in et16_v3_errs
        assert all(
            e.startswith(("controller_metadata_unverified:", "serving_artifact_unverified:")) for e in et16_v3_errs
        )

    # Verify actual cost is computed from real elapsed_s (<< $0.40 pre-call estimate)!
    assert et_rec["cost_source"] == "elapsed_rate_billing"
    assert et_rec["cost_usd"] == compute_modal_cost_usd(elapsed_s=et_rec["elapsed_s"], requires_gpu=False)
    assert et_rec["cost_usd"] < 0.05
    assert receipt["total_cost_usd"] == pytest.approx(et_rec["cost_usd"] + et16_rec["cost_usd"])


def test_f1_mutations_missing_artifact_and_incomplete_remote_result_fail_closed(tmp_path: Path) -> None:
    # 1. Direct container call with non-existent artifact paths MUST raise FileNotFoundError!
    with pytest.raises(FileNotFoundError, match="missing_artifact_file"):
        _load_serving_in_modal_container({
            "alias": "ExtraTrees",
            "artifact_path": str(tmp_path / "no_such.npz"),
            "metadata_path": str(tmp_path / "no_such.meta.json"),
            "fixture_payload": {"as_of": "2026-12-04", "symbols": ["2330", "2317"], "features": [[1.0], [2.0]]},
        })

    # 2. Host loader fails BEFORE Modal if artifact file on disk is missing!
    in_dir, _, _ = _build_real_tiny_artifacts_manifest(tmp_path / "missing_art")
    (in_dir / "artifacts" / "ExtraTrees.npz").unlink()
    fake_modal = _FakeModalModule(execute_real_fn=True)
    with pytest.raises(FileNotFoundError, match="missing_artifact_file"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_missing",
            card_id="704",
            candidates=("ExtraTrees",),
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )
    assert fake_modal.apps == []

    # 3. Remote result missing `loaded_ok` -> FAIL (never defaults to True)!
    in_dir2, _, _ = _build_real_tiny_artifacts_manifest(tmp_path / "bad_remote")
    bad_no_loaded = _FakeModalModule(
        execute_real_fn=False,
        override_return={"alias": "ExtraTrees", "elapsed_s": 1.0, "forward_output": make_forward_json_payload(n=12)},
    )
    with pytest.raises(RuntimeError, match="modal_remote_load_not_ok"):
        run_ephemeral_modal_load(
            input_dir=in_dir2,
            output_dir=tmp_path / "out_bad1",
            card_id="704",
            candidates=("ExtraTrees",),
            repo_root=REPO_ROOT,
            modal_module=bad_no_loaded,
        )

    # 4. Remote result missing `forward_output` -> FAIL!
    bad_no_fwd = _FakeModalModule(
        execute_real_fn=False,
        override_return={"alias": "ExtraTrees", "loaded_ok": True, "elapsed_s": 1.0},
    )
    with pytest.raises(ValueError, match="modal_forward_output_missing"):
        run_ephemeral_modal_load(
            input_dir=in_dir2,
            output_dir=tmp_path / "out_bad2",
            card_id="704",
            candidates=("ExtraTrees",),
            repo_root=REPO_ROOT,
            modal_module=bad_no_fwd,
        )

    # 5. Remote result missing `elapsed_s` -> FAIL!
    bad_no_elapsed = _FakeModalModule(
        execute_real_fn=False,
        override_return={"alias": "ExtraTrees", "loaded_ok": True, "forward_output": make_forward_json_payload(n=12)},
    )
    with pytest.raises(ValueError, match="modal_remote_elapsed_s_missing"):
        run_ephemeral_modal_load(
            input_dir=in_dir2,
            output_dir=tmp_path / "out_bad3",
            card_id="704",
            candidates=("ExtraTrees",),
            repo_root=REPO_ROOT,
            modal_module=bad_no_elapsed,
        )


def test_modal_ephemeral_loader_hard_budget_caps_704_and_726_and_unknown_type(tmp_path: Path) -> None:
    in_dir, _, _ = _build_real_tiny_artifacts_manifest(tmp_path / "cap_in", est_cost=0.60)
    fake_modal = _FakeModalModule(execute_real_fn=True)

    # 1. Attempting to override cap above #704 US$1.00 or #726 US$2.00 MUST fail closed!
    with pytest.raises(BudgetCapExceededError, match="budget_override_exceeds_hard_cap"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_over704",
            card_id="704",
            max_budget_usd=1.01,
            candidates=("ExtraTrees",),
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )
    with pytest.raises(BudgetCapExceededError, match="budget_override_exceeds_hard_cap"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_over726",
            card_id="726",
            max_budget_usd=2.01,
            candidates=("ExtraTrees",),
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )
    assert BUDGET_CAP_704_USD == 1.00 and BUDGET_CAP_726_USD == 2.00

    # 2. Cumulative estimated cost $1.20 > $1.00 cap on #704 -> blocked BEFORE creating Modal app!
    with pytest.raises(BudgetCapExceededError, match="estimated_cost_exceeds_hard_cap"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_cum704",
            card_id="704",
            candidates=("ExtraTrees", "ExtraTrees_MKT16O"),
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )
    assert fake_modal.apps == []

    # 3. Runtime post-call metered spend exceeds cap -> stops immediately!
    in_dir_low, _, _ = _build_real_tiny_artifacts_manifest(tmp_path / "low_est", est_cost=0.20)
    expensive_modal = _FakeModalModule(execute_real_fn=True, extra_billed_cost_usd=0.75)
    with pytest.raises(BudgetCapExceededError, match="post_call_budget_cap_exceeded"):
        run_ephemeral_modal_load(
            input_dir=in_dir_low,
            output_dir=tmp_path / "out_post",
            card_id="704",
            candidates=("ExtraTrees", "ExtraTrees_MKT16O"),
            repo_root=REPO_ROOT,
            modal_module=expensive_modal,
        )

    # 4. Unknown model type -> UnknownModelTypeError BEFORE touching Modal!
    with pytest.raises(UnknownModelTypeError):
        run_ephemeral_modal_load(
            input_dir=in_dir_low,
            output_dir=tmp_path / "out_unk",
            card_id="726",
            candidates=("UnrecognizedModel999",),
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )


# ---------------------------------------------------------------------------
# G-C2 & D7 (F2 & S1): All V3 #1-#18 types (incl. 16O & 18O) + ALL F2 mutations
# ---------------------------------------------------------------------------


def test_gc2_pass_all_19_v3_aliases_and_d7_pass_new_types(tmp_path: Path) -> None:
    # S1: V3_REQUIRED_ALIASES covers all 18 rows incl. both ExtraTrees_MKT16O & ExtraTrees_MKT18O (19 aliases).
    assert len(V3_REQUIRED_ALIASES) == 19
    assert "ExtraTrees_MKT16O" in V3_REQUIRED_ALIASES
    assert "ExtraTrees_MKT18O" in V3_REQUIRED_ALIASES

    gc2_dir = build_gc2_d7_fixture(tmp_path / "gc2_all", aliases=V3_REQUIRED_ALIASES, card_id="704", per_model_cost=0.04)
    out_gc2 = tmp_path / "gc2_out.json"
    rc = check_gc2_d7.main(["--input-dir", str(gc2_dir), "--gate", "G-C2", "--output", str(out_gc2)])
    rep = json.loads(out_gc2.read_text(encoding="utf-8"))
    gate = rep["gates"][0]
    assert gate["gate"] == "G-C2"
    assert gate["metrics"]["expected_model_type_count"] == 19
    assert gate["metrics"]["grade_E_count"] == 19
    assert gate["metrics"]["grade_D_count"] == 0
    assert gate["metrics"]["validate_release_artifact_receipts_ok"] is True
    assert gate["metrics"]["artifacts_missing_pit_binding_empty"] is True
    assert gate["metrics"]["total_cost_usd"] <= 1.00
    assert gate["metrics"]["summed_per_model_cost_usd"] == pytest.approx(gate["metrics"]["total_cost_usd"])

    if all_controller_blockers_merged(V3_REQUIRED_ALIASES):
        assert rc == 0
        assert gate["passed"] is True
        assert gate["metrics"]["unverified_type_count"] == 0
    else:
        # CR r5 F4: On pre-PR-#815 main, unmerged types are marked unverified and G-C2 MUST NOT PASS.
        assert rc == 1
        assert gate["passed"] is False
        assert gate["metrics"]["unverified_type_count"] > 0
        # All 11 already-merged types on main MUST have ZERO invariant failures!
        for merged_alias in (
            "LightGBM",
            "ExtraTrees",
            "TabM",
            "GNN",
            "TimeXer",
            "PatchTST",
            "iTransformer",
            "ALSTM",
            "ExtraTrees_MKT16",
            "TabM_MKT9",
            "LightGBM_NOETF",
        ):
            assert merged_alias not in gate["details"]["invariant_failures"]
            assert merged_alias not in gate["details"]["unverified_aliases"]

    # D7 with default v3-new (8 aliases) under $2.00 cap.
    d7_dir = build_gc2_d7_fixture(tmp_path / "d7_v3new", aliases=D7_REQUIRED_NEW_ALIASES, card_id="726", per_model_cost=0.15)
    cands_file = tmp_path / "d7_v3new.json"
    cands_file.write_text(json.dumps(list(D7_REQUIRED_NEW_ALIASES)), encoding="utf-8")
    out_d7 = tmp_path / "d7_out.json"
    rc_d7 = check_gc2_d7.main([
        "--input-dir", str(d7_dir),
        "--gate", "D7",
        "--candidates-file", str(cands_file),
        "--output", str(out_d7),
    ])
    rep_d7 = json.loads(out_d7.read_text(encoding="utf-8"))
    assert rep_d7["gates"][0]["gate"] == "D7"
    assert rep_d7["gates"][0]["metrics"]["budget_cap_usd"] == 2.00
    assert rep_d7["gates"][0]["metrics"]["compared_count"] == len(D7_REQUIRED_NEW_ALIASES)
    if all_controller_blockers_merged(D7_REQUIRED_NEW_ALIASES):
        assert rc_d7 == 0
        assert rep_d7["gates"][0]["passed"] is True
        assert rep_d7["gates"][0]["metrics"]["unverified_type_count"] == 0
    else:
        assert rc_d7 == 1
        assert rep_d7["gates"][0]["passed"] is False
        assert rep_d7["gates"][0]["metrics"]["unverified_type_count"] == len(D7_REQUIRED_NEW_ALIASES)

    # D7 with 12/29 PR-2b + #805 scope (7 aliases).
    d7_dec29_dir = build_gc2_d7_fixture(tmp_path / "d7_dec29", aliases=D7_DEC29_NEW_ALIASES, card_id="726", per_model_cost=0.15)
    out_d7_29 = tmp_path / "d7_dec29_out.json"
    rc_d7_29 = check_gc2_d7.main([
        "--input-dir", str(d7_dec29_dir),
        "--gate", "D7",
        "--d7-scope", "dec29-new",
        "--candidates", ",".join(D7_DEC29_NEW_ALIASES),
        "--output", str(out_d7_29),
    ])
    rep_d7_29 = json.loads(out_d7_29.read_text(encoding="utf-8"))
    if all_controller_blockers_merged(D7_DEC29_NEW_ALIASES):
        assert rc_d7_29 == 0
        assert rep_d7_29["gates"][0]["passed"] is True
        assert rep_d7_29["gates"][0]["metrics"]["unverified_type_count"] == 0
    else:
        assert rc_d7_29 == 1
        assert rep_d7_29["gates"][0]["passed"] is False
        assert rep_d7_29["gates"][0]["metrics"]["unverified_type_count"] > 0


def test_gc2_d7_f2_all_six_false_pass_mutations_fail(tmp_path: Path) -> None:
    # F2-1: `--candidates LightGBM` on G-C2 -> MUST FAIL (G-C2 requires ALL V3 types)!
    gc2_dir = build_gc2_d7_fixture(tmp_path / "f2_1", aliases=V3_REQUIRED_ALIASES, card_id="704")
    rep_narrow_gc2 = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2", candidates=("LightGBM",))
    assert rep_narrow_gc2["overall_passed"] is False
    assert "gc2_candidates_override_disallowed" in rep_narrow_gc2["gates"][0]["reason"]

    # F2-1b: `--candidates LightGBM` on D7 -> MUST FAIL (missing required D7 new types)!
    rep_narrow_d7 = check_gc2_d7.check_gc2_d7(gc2_dir, gate="D7", candidates=("LightGBM",))
    assert rep_narrow_d7["overall_passed"] is False
    assert "d7_missing_required_new_types" in rep_narrow_d7["gates"][0]["reason"]

    # F2-2: Release receipts only cover 5 models while G-C2 compares all 19 -> MUST FAIL!
    d_rec5 = build_gc2_d7_fixture(tmp_path / "f2_2", aliases=V3_REQUIRED_ALIASES, card_id="704")
    b_path = d_rec5 / "release_receipts_bundle.json"
    bundle = json.loads(b_path.read_text(encoding="utf-8"))
    keep5 = list(bundle["receipts"].keys())[:5]
    bundle["receipts"] = {k: bundle["receipts"][k] for k in keep5}
    b_path.write_text(json.dumps(bundle), encoding="utf-8")
    rep_rec5 = check_gc2_d7.check_gc2_d7(d_rec5, gate="G-C2")
    assert rep_rec5["overall_passed"] is False
    assert "release_receipts_missing_compared_models" in rep_rec5["gates"][0]["reason"]

    # F2-3a: Modal receipt `image_id` changed to another image -> MUST FAIL!
    d_img = build_gc2_d7_fixture(tmp_path / "f2_3", aliases=V3_REQUIRED_ALIASES, card_id="704")
    r_path = d_img / "modal_load_receipts.json"
    rec = json.loads(r_path.read_text(encoding="utf-8"))
    rec["image_id"] = "im-WRONGIMAGE999"
    for entry in rec["receipts"].values():
        entry["image_id"] = "im-WRONGIMAGE999"
    r_path.write_text(json.dumps(rec), encoding="utf-8")
    rep_img = check_gc2_d7.check_gc2_d7(d_img, gate="G-C2")
    assert rep_img["overall_passed"] is False
    assert "modal_consolidated_image_id_mismatch" in rep_img["gates"][0]["reason"]

    # F2-3b: Consolidated `image_id` valid, but ONE per-model receipt `image_id` altered -> MUST FAIL!
    d_img2 = build_gc2_d7_fixture(tmp_path / "f2_3b", aliases=V3_REQUIRED_ALIASES, card_id="704")
    r2_path = d_img2 / "modal_load_receipts.json"
    rec2 = json.loads(r2_path.read_text(encoding="utf-8"))
    rec2["receipts"]["MASTER"]["image_id"] = "im-OTHERIMAGE777"
    r2_path.write_text(json.dumps(rec2), encoding="utf-8")
    rep_img2 = check_gc2_d7.check_gc2_d7(d_img2, gate="G-C2")
    assert rep_img2["overall_passed"] is False
    assert "modal_image_id_mismatch" in str(rep_img2["gates"][0]["details"]["invariant_failures"])

    # F2-4: BOTH colab_forward and modal_forward all NaN -> MUST FAIL (NOT Grade E)!
    d_nan = build_gc2_d7_fixture(tmp_path / "f2_4", aliases=V3_REQUIRED_ALIASES, card_id="704")
    for side in ("colab_forward", "modal_forward"):
        fp = d_nan / side / "LightGBM.json"
        doc = json.loads(fp.read_text(encoding="utf-8"))
        doc["raw_scores"] = [float("nan")] * len(doc["raw_scores"])
        fp.write_text(json.dumps(doc), encoding="utf-8")
    rep_nan = check_gc2_d7.check_gc2_d7(d_nan, gate="G-C2")
    assert rep_nan["overall_passed"] is False
    assert "non_finite_values" in rep_nan["gates"][0]["reason"]

    # F2-5: BOTH colab_forward and modal_forward only 1 row -> MUST FAIL (NOT Grade E)!
    d_1row = build_gc2_d7_fixture(tmp_path / "f2_5", aliases=V3_REQUIRED_ALIASES, card_id="704")
    for side in ("colab_forward", "modal_forward"):
        fp = d_1row / side / "LightGBM.json"
        doc = json.loads(fp.read_text(encoding="utf-8"))
        for k in ("dates", "symbols", "raw_scores", "rank_scores"):
            doc[k] = doc[k][:1]
        fp.write_text(json.dumps(doc), encoding="utf-8")
    rep_1row = check_gc2_d7.check_gc2_d7(d_1row, gate="G-C2")
    assert rep_1row["overall_passed"] is False
    assert "forward_row_count_mismatch" in rep_1row["gates"][0]["reason"]

    # F2-6: Per-model costs sum to US$90 while `total_cost_usd` claims 0.36 -> MUST FAIL!
    d_cost = build_gc2_d7_fixture(tmp_path / "f2_6", aliases=V3_REQUIRED_ALIASES, card_id="704")
    rc_path = d_cost / "modal_load_receipts.json"
    rc_doc = json.loads(rc_path.read_text(encoding="utf-8"))
    for entry in rc_doc["receipts"].values():
        entry["cost_usd"] = 5.0  # 19 * $5 = $95 >> $1 cap
    rc_doc["total_cost_usd"] = 0.36
    rc_path.write_text(json.dumps(rc_doc), encoding="utf-8")
    rep_cost = check_gc2_d7.check_gc2_d7(d_cost, gate="G-C2")
    assert rep_cost["overall_passed"] is False
    assert "modal_summed_cost_exceeds_cap" in rep_cost["gates"][0]["reason"]
    assert "modal_total_cost_mismatch_sum" in rep_cost["gates"][0]["reason"]


def test_gc2_d7_mutations_drift_unknown_type_modernnca_bank_18o_and_pit_binding_fail(tmp_path: Path) -> None:
    # Mutation 1: D-grade drift on MASTER -> FAIL + aq_required=True (Wei D6)!
    d_drift = build_gc2_d7_fixture(tmp_path / "mut_drift", aliases=D7_REQUIRED_NEW_ALIASES, card_id="726")
    modal_master = d_drift / "modal_forward" / "MASTER.json"
    doc = json.loads(modal_master.read_text(encoding="utf-8"))
    doc["raw_scores"] = list(reversed(doc["raw_scores"]))
    modal_master.write_text(json.dumps(doc), encoding="utf-8")
    rep_drift = check_gc2_d7.check_gc2_d7(d_drift, gate="D7", candidates=D7_REQUIRED_NEW_ALIASES)
    assert rep_drift["overall_passed"] is False
    assert rep_drift["gates"][0]["metrics"]["grade_D_count"] == 1
    assert rep_drift["gates"][0]["metrics"]["aq_required"] is True

    # Mutation 2: ModernNCA bank_rows != 8192 -> FAIL!
    d_nca = build_gc2_d7_fixture(tmp_path / "mut_nca", aliases=V3_REQUIRED_ALIASES, card_id="704")
    rec_path = d_nca / "modal_load_receipts.json"
    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    rec["receipts"]["ModernNCA"]["invariants"]["bank_rows"] = 4096
    rec_path.write_text(json.dumps(rec), encoding="utf-8")
    rep_nca = check_gc2_d7.check_gc2_d7(d_nca, gate="G-C2")
    assert rep_nca["overall_passed"] is False
    assert "modernnca_bank_rows_invalid" in str(rep_nca["gates"][0]["details"]["invariant_failures"])

    # Mutation 3 (S1): ExtraTrees_MKT18O wrong feature_count (145 instead of 147) -> FAIL!
    d_18o = build_gc2_d7_fixture(tmp_path / "mut_18o", aliases=V3_REQUIRED_ALIASES, card_id="704")
    r18_path = d_18o / "modal_load_receipts.json"
    r18 = json.loads(r18_path.read_text(encoding="utf-8"))
    r18["receipts"]["ExtraTrees_MKT18O"]["invariants"]["feature_count"] = 145
    r18_path.write_text(json.dumps(r18), encoding="utf-8")
    rep_18o = check_gc2_d7.check_gc2_d7(d_18o, gate="G-C2")
    assert rep_18o["overall_passed"] is False
    assert "official_flow_feature_count_mismatch" in str(rep_18o["gates"][0]["details"]["invariant_failures"])

    # Mutation 4: Unrecognized model type on D7 -> FAIL!
    rep_unk = check_gc2_d7.check_gc2_d7(
        d_drift,
        gate="D7",
        candidates=(*D7_REQUIRED_NEW_ALIASES, "MysteryModelV99"),
    )
    assert rep_unk["overall_passed"] is False
    assert "unknown_model_types" in rep_unk["gates"][0]["reason"]

    # Mutation 5: Broken PIT binding in ModernNCA metadata (not just LightGBM!) -> FAIL!
    d_pit = build_gc2_d7_fixture(tmp_path / "mut_pit", aliases=V3_REQUIRED_ALIASES, card_id="704")
    bundle = json.loads((d_pit / "release_receipts_bundle.json").read_text(encoding="utf-8"))
    nca_meta_rel = bundle["receipts"]["ModernNCA"]["metadata_path"]
    meta_file = d_pit / "artifacts" / nca_meta_rel
    meta_doc = json.loads(meta_file.read_text(encoding="utf-8"))
    meta_doc["point_in_time_vintage_certified"] = False
    meta_file.write_text(json.dumps(meta_doc), encoding="utf-8")
    rep_pit = check_gc2_d7.check_gc2_d7(d_pit, gate="G-C2")
    assert rep_pit["overall_passed"] is False
    assert rep_pit["gates"][0]["metrics"]["artifacts_missing_pit_binding_empty"] is False
    assert "ModernNCA" in rep_pit["gates"][0]["reason"]


# ---------------------------------------------------------------------------
# G-C3 (S3): Controller external full-fit branch with FakeD1Client & 0 webhooks
# ---------------------------------------------------------------------------


def _build_gc3_fixture(tmp_path: Path) -> Path:
    from services.alpha_model_roster import R33_MODELS
    from services.formal_feature_contract import R33_PROFILE
    from services.model_artifact_registry import build_artifact_records_from_retrain_followup
    from services.r33_monthly_lifecycle import register_candidates

    root = tmp_path / "gc3"
    artifacts_dir = root / "artifacts"
    artifacts_dir.mkdir(parents=True, exist_ok=True)

    roster = list(R33_MODELS)
    cohort_id = "c-r33-gc3-rehearsal"
    cutoff = "2026-12-04"
    run_id = "universal-20261204-gc3-rehearsal"
    manifest_checksum = "1" * 64
    pit_sha = "e" * 64
    pit_contract = "pit-contract-v2"
    target_sem = "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
    version = "v-r33-gc3"

    head = live_head_sha()
    manifest: dict[str, Any] = {
        "cohort_id": cohort_id,
        "manifest_checksum": manifest_checksum,
        "end_date": "2026-11-27",
        "model_profile_schema_version": R33_PROFILE,
        "producer_source_sha": head,
    }
    pit_cert = {"receipt": {"contract_version": pit_contract}, "receipt_sha256": pit_sha}
    selection_stamp = {"cohort_id": cohort_id, "manifest_checksum": manifest_checksum, "receipt_checksum": "9" * 64}

    # Forward-compatibility with PR #815 (`services.r33_full_fit_epochs`): populate 7 fold metadata files
    # when `r33_full_fit_epochs` is merged and `roster` includes ModernNCA/MASTER aliases.
    gc3_deployment_epochs: dict[str, dict[str, Any]] | None = None
    if importlib.util.find_spec("services.r33_full_fit_epochs") is not None:
        from services.r33_full_fit_epochs import (
            applicable_aliases,
            canonical_metadata_sha256,
            max_epochs_for_alias,
            median_full_fit_epochs,
        )

        app_aliases = applicable_aliases(roster)
        if app_aliases:
            gc3_windows: list[dict[str, Any]] = []
            ep_by_alias: dict[str, int] = {
                a: min(10, max_epochs_for_alias(a, schema_version=R33_PROFILE)) for a in app_aliases
            }
            shas_by_alias: dict[str, list[str]] = {a: [] for a in app_aliases}
            for wid in range(7):
                mm: dict[str, Any] = {}
                for a in app_aliases:
                    fold_meta_rel = f"walk_forward/oof_cohorts/{cohort_id}/w{wid}/{a}.meta.json"
                    fold_meta_doc = {
                        "model_name": a,
                        "producer_source_sha": head,
                        "fit_report": {
                            "mode": "fold",
                            "window_id": wid,
                            "median_best_epochs_trained": ep_by_alias[a],
                        },
                        "metrics": {"median_best_epochs_trained": ep_by_alias[a]},
                    }
                    fm_file = artifacts_dir / fold_meta_rel
                    fm_file.parent.mkdir(parents=True, exist_ok=True)
                    fm_file.write_text(json.dumps(fold_meta_doc, sort_keys=True), encoding="utf-8")
                    shas_by_alias[a].append(canonical_metadata_sha256(fold_meta_doc))
                    mm[a] = {"status": "ready", "metadata_path": fold_meta_rel}
                gc3_windows.append({
                    "window_id": wid,
                    "source_producer_source_sha": head,
                    "model_metrics": mm,
                })
            manifest["windows"] = gc3_windows
            manifest["aggregate"] = {"n_windows_total": 7, "oof_ready_folds": 7}
            gc3_deployment_epochs = {
                a: {
                    "fold_values": [ep_by_alias[a]] * 7,
                    "window_ids": list(range(7)),
                    "metadata_sha256": shas_by_alias[a],
                    "epochs": median_full_fit_epochs([ep_by_alias[a]] * 7),
                }
                for a in app_aliases
            }

    train_regs: dict[str, Any] = {}
    for model_name in roster:
        meta_rel = f"universal/artifacts/{run_id}/{model_name}.meta.json"
        art_rel = f"universal/artifacts/{run_id}/{model_name}.bin"
        meta_doc: dict[str, Any] = {
            "model_name": model_name,
            "version": version,
            "target_semantic_version": target_sem,
            "point_in_time_vintage_certified": True,
            "pit_certification_sha256": pit_sha,
            "pit_contract_version": pit_contract,
        }
        if gc3_deployment_epochs and model_name in gc3_deployment_epochs:
            dep_entry = gc3_deployment_epochs[model_name]
            meta_doc["deployment_fit"] = {"epochs": dep_entry["epochs"]}
            meta_doc["fit_report"] = {"fold_early_stop_epochs": list(dep_entry["fold_values"])}
        art_bytes = f"weights:{model_name}".encode("utf-8")
        meta_file = artifacts_dir / meta_rel
        meta_file.parent.mkdir(parents=True, exist_ok=True)
        meta_file.write_text(json.dumps(meta_doc, sort_keys=True), encoding="utf-8")
        art_file = artifacts_dir / art_rel
        art_file.write_bytes(art_bytes)

        train_regs[model_name] = {
            "status": "ok",
            "registered": True,
            "artifact_id": f"{model_name}:{version}:oof_full_fit_release",
            "model_name": model_name,
            "version": version,
            "candidate_type": "oof_full_fit_release",
            "state": "offline_strong_pass",
            "gcs_path": art_rel,
            "artifact_path": art_rel,
            "metadata_path": meta_rel,
            "checksum": "sha256:" + hashlib.sha256(art_bytes).hexdigest(),
            "training_run_id": run_id,
            "training_manifest_path": f"walk_forward/oof_cohorts/{cohort_id}/manifest.json",
            "source_run_date": cutoff,
            "trained_from_snapshot": f"oof_full_fit:{cohort_id}:{manifest_checksum}",
            "feature_policy_version": "formal131-v1",
            "offline_gate_decision": "PASS",
            "metadata": meta_doc,
            "oof_promotion_evidence": {
                "schema_version": "model-cpcv-evidence-v1",
                "method": "outer_purged_walk_forward_rank_ic",
                "decision": "PASS",
                "passed": True,
                "failed_gates": [],
                "folds": 7,
                "min_test_rows": 100,
                "coverage_mean": 1.0,
            },
        }

    terminal_payload = {
        "status": "completed",
        "run_id": run_id,
        "run_date": cutoff,
        "candidate_type": "oof_full_fit_release",
        "candidate_version": version,
        "cohort_id": cohort_id,
        "promotion_eligible_models": roster,
        "oof_lifecycle_resume": {
            "schema_version": "active8-oof-lifecycle-resume-v1",
            "cohort_id": cohort_id,
            "source_manifest_checksum": manifest_checksum,
            "knowledge_cutoff_date": cutoff,
            "cadence": "monthly",
        },
        "stages": {"train": {"artifact_registrations": train_regs}},
    }

    receipt = {
        "schema_version": "active8-oof-full-fit-receipt-v1",
        "run_key": DEFAULT_TEST_RUN_KEY,
        "input_identity": f"gc3-{cohort_id}-{run_id}",
        "status": "dispatched",
        "cohort_id": cohort_id,
        "knowledge_cutoff_date": cutoff,
        "run_id": run_id,
        "attempt": 1,
        "release_models": roster,
        "promotion_eligible_models": roster,
        "pit_certification_sha256": pit_sha,
        "dispatch": {
            "status": "dispatched",
            "run_id": run_id,
            "lock_key": f"retrain:{cutoff}",
            "orchestrator_result": {
                "producer": "colab",
                "request_path": f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.{run_id}.request.json",
                "request_sha256": "7" * 64,
            },
        },
    }

    FakeD1Client, _ = load_c4_fakes(REPO_ROOT)
    preview_d1 = FakeD1Client()
    records = build_artifact_records_from_retrain_followup(terminal_payload)
    for rec in records:
        preview_d1.artifact_rows[rec["artifact_id"]] = {
            "artifact_id": rec["artifact_id"],
            "model_name": rec["model_name"],
            "version": rec["version"],
            "candidate_type": rec["candidate_type"],
            "state": rec["state"],
            "artifact_path": rec["artifact_path"],
            "metadata_path": rec["metadata_path"],
            "checksum": rec["checksum"],
            "training_run_id": rec["training_run_id"],
            "training_manifest_path": rec["training_manifest_path"],
            "source_run_date": rec["source_run_date"],
            "trained_from_snapshot": rec["trained_from_snapshot"],
            "feature_policy_version": rec["feature_policy_version"],
            "offline_gate_decision": rec["offline_gate_decision"],
            "offline_evidence_json": json.dumps(rec.get("offline_evidence") or {}, sort_keys=True),
            "shadow_evidence_json": json.dumps(rec.get("shadow_evidence") or {}, sort_keys=True),
            "promotion_decision": rec.get("promotion_decision") or "not_evaluated",
            "approval_state": rec.get("approval_state") or "not_required",
        }
    reg_kwargs: dict[str, Any] = {}
    if gc3_deployment_epochs and "deployment_epochs" in inspect.signature(register_candidates).parameters:
        from scripts.r33_colab.rehearsal.common import hydrate_fake_bucket_from_dir

        reg_kwargs["deployment_epochs"] = gc3_deployment_epochs
        reg_kwargs["bucket"] = hydrate_fake_bucket_from_dir(artifacts_dir, repo_root=REPO_ROOT)
    expected_registry = register_candidates(
        list(preview_d1.artifact_rows.values()),
        release_models=roster,
        expected_run_id=run_id,
        upsert=lambda *a, **k: {"success": True},
        selection_stamp=selection_stamp,
        **reg_kwargs,
    )

    (root / "manifest.json").write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    (root / "receipt.json").write_text(json.dumps(receipt, sort_keys=True), encoding="utf-8")
    (root / "terminal.json").write_text(json.dumps(terminal_payload, sort_keys=True), encoding="utf-8")
    (root / "pit_certification.json").write_text(json.dumps(pit_cert, sort_keys=True), encoding="utf-8")
    (root / "selection_stamp.json").write_text(json.dumps(selection_stamp, sort_keys=True), encoding="utf-8")
    (root / "expected_release_registry.json").write_text(json.dumps(expected_registry, sort_keys=True), encoding="utf-8")
    return root


def test_gc3_pass_external_full_fit_branch_and_s3_stub_disclosure(tmp_path: Path) -> None:
    gc3_dir = _build_gc3_fixture(tmp_path)
    out_json = tmp_path / "gc3_out.json"
    rc = check_gc3.main(["--input-dir", str(gc3_dir), "--output", str(out_json)])
    assert rc == 0

    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["overall_passed"] is True
    gate = rep["gates"][0]
    assert gate["gate"] == "G-C3"
    assert gate["metrics"]["release_registry_matches_expected"] is True
    assert gate["metrics"]["candidate_registry_complete"] is True
    assert gate["metrics"]["artifacts_missing_pit_binding_count"] == 0
    assert gate["metrics"]["webhooks_sent"] == 0
    assert gate["metrics"]["modal_calls"] == 0
    # S3: Explicitly discloses that dispatch plan & input_identity are stubbed / not verified!
    assert gate["details"]["unverified_components"] == [
        "build_oof_full_fit_dispatch_plan",
        "full_fit_input_identity",
    ]
    assert "這兩項沒有驗到" in gate["details"]["stub_disclosure"]
    assert any("這兩項沒有驗到" in note for note in rep["inferred_notes"])


def test_gc3_mutation_registry_mismatch_and_noncanonical_terminal_fail(tmp_path: Path) -> None:
    gc3_dir = _build_gc3_fixture(tmp_path)

    exp_path = gc3_dir / "expected_release_registry.json"
    exp_doc = json.loads(exp_path.read_text(encoding="utf-8"))
    exp_doc["training_run_id"] = "tampered-run-id"
    exp_path.write_text(json.dumps(exp_doc, sort_keys=True), encoding="utf-8")
    rep1 = check_gc3.check_gc3(gc3_dir)
    assert rep1["overall_passed"] is False
    assert "release_registry_mismatch_verifier_expectation" in rep1["gates"][0]["reason"]

    gc3_dir2 = _build_gc3_fixture(tmp_path / "case2")
    t_path = gc3_dir2 / "terminal.json"
    t_path.write_text(json.dumps(json.loads(t_path.read_text(encoding="utf-8")), indent=2), encoding="utf-8")
    rep2 = check_gc3.check_gc3(gc3_dir2)
    assert rep2["overall_passed"] is False
    assert "terminal_json_not_canonical_sort_keys" in rep2["gates"][0]["reason"]

    t_path.unlink()
    assert check_gc3.check_gc3(gc3_dir2)["overall_passed"] is False


# ---------------------------------------------------------------------------
# report.py (F3): Default all-11 gates incl. G-C1, provenance, freshness, no duplicates
# ---------------------------------------------------------------------------


def _write_gate_file(
    folder: Path,
    filename: str,
    *,
    gate: str,
    passed: bool = True,
    reason: str = "ok",
    metrics: dict[str, Any] | None = None,
    evidence_level: str = EVIDENCE_VERIFIED,
    inferred_notes: list[str] | None = None,
    live_sha: str | None = None,
    cohort_id: str = DEFAULT_TEST_COHORT_ID,
    run_key: str | None = None,
    generated_at: str | None = None,
) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    ts = generated_at or datetime.now(timezone.utc).isoformat()
    if run_key is None:
        if gate in OOF_GROUP_GATES:
            eff_rk = DEFAULT_TEST_OOF_RUN_KEY
        elif gate in FULL_FIT_GROUP_GATES:
            eff_rk = DEFAULT_TEST_FF_RUN_KEY
        elif gate == "D7":
            eff_rk = DEFAULT_TEST_D7_RUN_KEY
        else:
            eff_rk = derive_run_key(cohort_id, "oof", "d" * 64)
    else:
        eff_rk = run_key
    eff_metrics = dict(metrics or {})
    if gate == "G-B1":
        eff_metrics.setdefault("expected_folds", 7)
        eff_metrics.setdefault("roster_source", "live_import")
    elif gate == "G-B3":
        eff_metrics.setdefault("windows_compared", 7)
        eff_metrics.setdefault("expected_folds", 7)
    rep = build_gate_report(
        script=f"check_{gate.lower().replace('-', '')}",
        input_dir=folder,
        gates=[
            GateRow(
                gate=gate,
                passed=passed,
                reason=reason,
                metrics=eff_metrics,
                evidence_level=evidence_level,
            )
        ],
        inferred_notes=inferred_notes or (),
        live_sha=live_sha if live_sha is not None else live_head_sha(),
        cohort_id=cohort_id,
        run_key=eff_rk,
        generated_at=ts,
    )
    target = folder / filename
    write_gate_report(rep, target)
    return target


def _write_realistic_11_gates(
    gates_dir: Path,
    *,
    live_sha: str | None = None,
    live_cohort: str = DEFAULT_TEST_COHORT_ID,
    dec_sha: str = "d" * 40,
    dec_cohort: str = "active8-oof-v5-r33-dec2026-baseline",
    now: datetime | None = None,
    gc1_age_days: int = 10,
) -> dict[str, Any]:
    """Write all 11 passing gates using real `derive_run_key` OOF/FF/D7 keys + distinct Dec G-C1 baseline."""
    ref_now = now or datetime.now(timezone.utc)
    eff_live_sha = live_sha or live_head_sha()
    oof_rk = derive_run_key(live_cohort, "oof", "1" * 64)
    ff_rk = derive_run_key(live_cohort, "full_fit", "2" * 64)
    d7_rk = derive_run_key(live_cohort, "full_fit", "3" * 64)
    gc1_rk = derive_run_key(dec_cohort, "oof", "4" * 64)

    for idx, g in enumerate(DEFAULT_EXPECTED_GATES):
        if g == "G-C1":
            _write_gate_file(
                gates_dir,
                f"{idx:02d}_{g}.json",
                gate=g,
                live_sha=dec_sha,
                cohort_id=dec_cohort,
                run_key=gc1_rk,
                generated_at=(ref_now - timedelta(days=gc1_age_days)).isoformat(),
                metrics={"checked": True},
            )
        elif g in OOF_GROUP_GATES:
            _write_gate_file(
                gates_dir,
                f"{idx:02d}_{g}.json",
                gate=g,
                live_sha=eff_live_sha,
                cohort_id=live_cohort,
                run_key=oof_rk,
                generated_at=(ref_now - timedelta(days=2)).isoformat(),
                metrics={"checked": True},
            )
        elif g in FULL_FIT_GROUP_GATES:
            _write_gate_file(
                gates_dir,
                f"{idx:02d}_{g}.json",
                gate=g,
                live_sha=eff_live_sha,
                cohort_id=live_cohort,
                run_key=ff_rk,
                generated_at=(ref_now - timedelta(hours=4)).isoformat(),
                metrics={"checked": True},
                inferred_notes=["推估 1 月月訓 Part 2 約需 3-10 CU。"] if g == "G-C2" else None,
            )
        else:  # D7
            _write_gate_file(
                gates_dir,
                f"{idx:02d}_{g}.json",
                gate=g,
                live_sha=eff_live_sha,
                cohort_id=live_cohort,
                run_key=d7_rk,
                generated_at=(ref_now - timedelta(hours=2)).isoformat(),
                metrics={"checked": True},
            )
    return {
        "live_sha": eff_live_sha,
        "live_cohort": live_cohort,
        "dec_sha": dec_sha,
        "dec_cohort": dec_cohort,
        "oof_rk": oof_rk,
        "ff_rk": ff_rk,
        "d7_rk": d7_rk,
    }


def test_report_pass_all_11_default_gates_with_real_3group_provenance(tmp_path: Path) -> None:
    """CR r2 F2 positive test: real OOF `r33-oof-`, FF `r33-ff-`, separate D7 `r33-ff-`, and Dec G-C1 (10d older) PASS!"""
    gates_dir = tmp_path / "gates_all11"
    meta = _write_realistic_11_gates(gates_dir, gc1_age_days=10)

    out_md = tmp_path / "REPORT.md"
    out_sum = tmp_path / "summary.json"
    rc = report.main([
        "--input-dir", str(gates_dir),
        "--gc1-sha", meta["dec_sha"],
        "--gc1-cohort", meta["dec_cohort"],
        "--output", str(out_md),
        "--summary-json", str(out_sum),
    ])
    assert rc == 0

    summary = json.loads(out_sum.read_text(encoding="utf-8"))
    assert summary["overall_passed"] is True
    assert summary["passed_count"] == 11
    assert summary["total_count"] == 11
    assert summary["part2_decidable"] is True
    assert summary["gc1_present"] is True
    assert summary["live_sha"] == meta["live_sha"]
    assert summary["cohort_id"] == meta["live_cohort"]
    assert summary["oof_run_key"] == meta["oof_rk"]
    assert summary["full_fit_run_key"] == meta["ff_rk"]
    assert summary["d7_run_key"] == meta["d7_rk"]
    assert summary["gc1_live_sha"] == meta["dec_sha"]
    assert summary["gc1_cohort_id"] == meta["dec_cohort"]

    md_text = out_md.read_text(encoding="utf-8")
    first_line = md_text.splitlines()[0]
    assert first_line.startswith("結論：本次演練全部 11/11 個 gate 通過")
    assert "## 【已證實】" in md_text
    assert "## 【推論】" in md_text
    assert md_text.index("## 【已證實】") < md_text.index("## 【推論】")
    assert "推估 1 月月訓 Part 2 約需 3-10 CU。" in md_text[md_text.index("## 【推論】"):]


def test_report_f2_3group_provenance_mutations_fail(tmp_path: Path) -> None:
    """CR r2 F2 negative tests: swapping ANY gate to another rehearsal's cohort/SHA/wrong run_key prefix MUST FAIL."""
    # 1. Swap G-B3, G-C2, D7, or G-C1 cohort to another rehearsal -> MUST FAIL!
    for idx, target_gate in ((2, "G-B3"), (7, "G-C2"), (10, "D7"), (6, "G-C1")):
        d = tmp_path / f"mut_cohort_{target_gate}"
        meta = _write_realistic_11_gates(d)
        fp = d / f"{idx:02d}_{target_gate}.json"
        doc = json.loads(fp.read_text(encoding="utf-8"))
        doc["cohort_id"] = "other-unrelated-rehearsal-cohort"
        fp.write_text(json.dumps(doc), encoding="utf-8")
        summary, _ = report.merge_gate_reports(
            input_dir=d,
            gc1_expected_sha=meta["dec_sha"],
            gc1_expected_cohort=meta["dec_cohort"],
        )
        assert summary["overall_passed"] is False, f"Swapping cohort on {target_gate} must fail"
        assert summary["part2_decidable"] is False

    # 2. G-C2 uses OOF `r33-oof-` run_key instead of `r33-ff-` -> MUST FAIL!
    d_bad_prefix = tmp_path / "mut_ff_prefix"
    meta = _write_realistic_11_gates(d_bad_prefix)
    gc2_fp = d_bad_prefix / "07_G-C2.json"
    doc = json.loads(gc2_fp.read_text(encoding="utf-8"))
    doc["run_key"] = meta["oof_rk"]
    gc2_fp.write_text(json.dumps(doc), encoding="utf-8")
    sum_prefix, _ = report.merge_gate_reports(
        input_dir=d_bad_prefix,
        gc1_expected_sha=meta["dec_sha"],
        gc1_expected_cohort=meta["dec_cohort"],
    )
    assert sum_prefix["overall_passed"] is False
    assert any("full_fit_run_key_invalid" in e for e in sum_prefix["errors"])

    # 3. G-C3 has a different `r33-ff-` run_key than G-C2 -> MUST FAIL!
    d_ff_mismatch = tmp_path / "mut_ff_mismatch"
    meta = _write_realistic_11_gates(d_ff_mismatch)
    gc3_fp = d_ff_mismatch / "08_G-C3.json"
    doc = json.loads(gc3_fp.read_text(encoding="utf-8"))
    doc["run_key"] = derive_run_key(meta["live_cohort"], "full_fit", "9" * 64)
    gc3_fp.write_text(json.dumps(doc), encoding="utf-8")
    sum_ff_mm, _ = report.merge_gate_reports(
        input_dir=d_ff_mismatch,
        gc1_expected_sha=meta["dec_sha"],
        gc1_expected_cohort=meta["dec_cohort"],
    )
    assert sum_ff_mm["overall_passed"] is False
    assert any("full_fit_run_key_mismatch_across_gc_gates" in e for e in sum_ff_mm["errors"])

    # 4. Omitting `--gc1-sha` / `--gc1-cohort` when G-C1 is present -> MUST FAIL!
    d_no_gc1_args = tmp_path / "mut_no_gc1_args"
    _write_realistic_11_gates(d_no_gc1_args)
    sum_no_args, _ = report.merge_gate_reports(input_dir=d_no_gc1_args)
    assert sum_no_args["overall_passed"] is False
    assert "gc1_expected_sha_required" in sum_no_args["errors"]
    assert "gc1_expected_cohort_required" in sum_no_args["errors"]

    # 5. Live gates spanning > 7 days (G-B1 9 days before G-C4) -> MUST FAIL (G-C1 at 10d is allowed, live >7d is NOT)!
    d_live_span = tmp_path / "mut_live_span"
    ref_now = datetime.now(timezone.utc)
    meta = _write_realistic_11_gates(d_live_span, now=ref_now, gc1_age_days=10)
    gb1_fp = d_live_span / "00_G-B1.json"
    doc = json.loads(gb1_fp.read_text(encoding="utf-8"))
    doc["generated_at"] = (ref_now - timedelta(days=9)).isoformat()
    gb1_fp.write_text(json.dumps(doc), encoding="utf-8")
    sum_span, _ = report.merge_gate_reports(
        input_dir=d_live_span,
        gc1_expected_sha=meta["dec_sha"],
        gc1_expected_cohort=meta["dec_cohort"],
        now=ref_now,
    )
    assert sum_span["overall_passed"] is False
    assert any("rehearsal_timestamp_span_exceeded" in e for e in sum_span["errors"])


def test_report_f3_all_false_pass_mutations_fail(tmp_path: Path) -> None:
    dec_sha = "d" * 40
    dec_cohort = "active8-oof-v5-r33-dec2026-baseline"

    # F3-1: Only 1 gate JSON (G-B1 PASS) with default args -> MUST FAIL (never "全部 1/1 通過")!
    d_one = tmp_path / "f3_one"
    _write_gate_file(d_one, "gb1.json", gate="G-B1", metrics={"actual_artifact_count": 161})
    sum1, md1 = report.merge_gate_reports(input_dir=d_one)
    assert sum1["overall_passed"] is False
    assert "G-C1" in sum1["missing_expected_gates"]
    assert sum1["part2_decidable"] is False
    assert md1.splitlines()[0].startswith("結論：本次演練未通過")
    assert "還缺 G-C1，不能判定 Part 2" in md1

    # F3-2: All 10 non-G-C1 gates PASS, missing ONLY G-C1 -> MUST FAIL & state cannot decide Part 2!
    d_no_gc1 = tmp_path / "f3_no_gc1"
    for idx, g in enumerate(g for g in DEFAULT_EXPECTED_GATES if g != "G-C1"):
        _write_gate_file(d_no_gc1, f"{idx:02d}_{g}.json", gate=g)
    sum2, md2 = report.merge_gate_reports(input_dir=d_no_gc1)
    assert sum2["overall_passed"] is False
    assert sum2["missing_expected_gates"] == ["G-C1"]
    assert sum2["part2_decidable"] is False
    assert "還缺 G-C1，不能判定 Part 2" in md2.splitlines()[0]

    # F3-3: All 11 gates PASS, but G-B1 generated_at is stale 2026-01-01 -> MUST FAIL!
    d_stale = tmp_path / "f3_stale"
    meta = _write_realistic_11_gates(d_stale, dec_sha=dec_sha, dec_cohort=dec_cohort)
    gb1_fp = d_stale / "00_G-B1.json"
    doc = json.loads(gb1_fp.read_text(encoding="utf-8"))
    doc["generated_at"] = "2026-01-01T00:00:00+00:00"
    gb1_fp.write_text(json.dumps(doc), encoding="utf-8")
    sum3, _ = report.merge_gate_reports(
        input_dir=d_stale,
        gc1_expected_sha=meta["dec_sha"],
        gc1_expected_cohort=meta["dec_cohort"],
    )
    assert sum3["overall_passed"] is False
    assert any("stale_gate_timestamp" in e for e in sum3["errors"])
    assert any("rehearsal_timestamp_span_exceeded" in e for e in sum3["errors"])

    # F3-4: Duplicate G-B1 (both PASS: artifact_count=161 vs artifact_count=7) -> MUST FAIL!
    d_dup = tmp_path / "f3_dup"
    meta = _write_realistic_11_gates(d_dup, dec_sha=dec_sha, dec_cohort=dec_cohort)
    _write_gate_file(
        d_dup,
        "99_G-B1_dup.json",
        gate="G-B1",
        live_sha=meta["live_sha"],
        cohort_id=meta["live_cohort"],
        run_key=meta["oof_rk"],
        metrics={"actual_artifact_count": 7},
    )
    sum4, _ = report.merge_gate_reports(
        input_dir=d_dup,
        gc1_expected_sha=meta["dec_sha"],
        gc1_expected_cohort=meta["dec_cohort"],
    )
    assert sum4["overall_passed"] is False
    assert "G-B1" in sum4["duplicate_gates"]
    assert any("duplicate_gate:G-B1" in e for e in sum4["errors"])

    # F3-5: Mismatched live_sha across live gates -> MUST FAIL!
    d_sha = tmp_path / "f3_sha"
    meta = _write_realistic_11_gates(d_sha, dec_sha=dec_sha, dec_cohort=dec_cohort)
    other_sha = "a" * 40 if live_head_sha() != "a" * 40 else "b" * 40
    gb2_fp = d_sha / "01_G-B2.json"
    doc = json.loads(gb2_fp.read_text(encoding="utf-8"))
    doc["live_sha"] = other_sha
    gb2_fp.write_text(json.dumps(doc), encoding="utf-8")
    sum5, _ = report.merge_gate_reports(
        input_dir=d_sha,
        gc1_expected_sha=meta["dec_sha"],
        gc1_expected_cohort=meta["dec_cohort"],
    )
    assert sum5["overall_passed"] is False
    assert any("live_sha_mismatch_across_gates" in e for e in sum5["errors"])

    # F3-6: `passed: "true"` (string instead of bool) -> MUST FAIL!
    d_str = tmp_path / "f3_str_passed"
    p = _write_gate_file(d_str, "gb1.json", gate="G-B1")
    doc = json.loads(p.read_text(encoding="utf-8"))
    doc["gates"][0]["passed"] = "true"
    p.write_text(json.dumps(doc), encoding="utf-8")
    sum6, _ = report.merge_gate_reports(input_dir=d_str, expected_gates=["G-B1"])
    assert sum6["overall_passed"] is False
    assert any("invalid_passed_type" in e for e in sum6["errors"])

    # Corrupt JSON -> MUST FAIL!
    (d_str / "broken.json").write_text("{not valid json", encoding="utf-8")
    sum7, _ = report.merge_gate_reports(input_dir=d_str, expected_gates=["G-B1"])
    assert sum7["overall_passed"] is False
    assert any("unreadable_gate_json" in e for e in sum7["errors"])


def test_s2_end_to_end_real_cli_to_gates_to_report_pass_and_mutation_fail(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """CR r2 S2: End-to-end chain from real upload wrapper + real verify_publish CLI -> real gate checkers -> report.py."""
    head = live_head_sha()
    live_cohort = DEFAULT_TEST_COHORT_ID
    dec_sha = "d" * 40
    dec_cohort = "active8-oof-v5-r33-dec2026-baseline"

    # 1. Build a real rehearsal OOF outbox and derive its exact OOF run_key!
    fx = build_rehearsal_oof_dir(
        tmp_path / "e2e_oof",
        cohort_id=live_cohort,
        producer_sha=head,
        shadow_prefix="shadow/r33-e2e",
    )
    real_oof_rk = derive_run_key(live_cohort, "oof", fx["run_meta"]["expected_request_sha256"])
    fx["run_meta"]["run_key"] = real_oof_rk
    (fx["root"] / "run_meta.json").write_text(json.dumps(fx["run_meta"], sort_keys=True), encoding="utf-8")

    gates_dir = tmp_path / "e2e_gates"
    gates_dir.mkdir(parents=True, exist_ok=True)

    # 2. Real G-B1 CLI -> gates_dir/00_G-B1.json
    assert check_gb1.main([
        "--input-dir", str(fx["root"]),
        "--live-sha", head,
        "--output", str(gates_dir / "00_G-B1.json"),
    ]) == 0

    # 3. Real G-B6 upload Run 1 (wrapper, interrupt=3) + Run 2 (wrapper, no interrupt) -> check_gb6 CLI (NO --run-key!)
    _, FakeBucket = load_c4_fakes(REPO_ROOT)
    bucket = FakeBucket()
    gb6_logs = tmp_path / "e2e_gb6_logs"
    e2e_cu_root = build_shadow_b_runs_root(
        tmp_path / "e2e_cu_runs",
        runs=[{"run_key": real_oof_rk, "cumulative_cu": 65.0}],
        year_month="2026-12",
    )
    e2e_wrapper_args = [
        "--mode", "oof",
        "--outbox", str(fx["outbox_dir"]),
        "--vm-sha-manifest", str(fx["root"] / "vm_sha256_manifest.json"),
        "--request-json", str(fx["root"] / "oof_request.json"),
        "--expected-request-sha256", fx["run_meta"]["expected_request_sha256"],
        "--code-tar-commit-sha", head,
        "--run-meta-json", str(fx["root"] / "run_meta.json"),
        "--staged-inputs", str(fx["staged_dir"]),
        "--runs-root", str(e2e_cu_root),
        "--cu-month", "2026-12",
        "--upload",
        "--shadow-prefix", "shadow/r33-e2e",
    ]
    rc1 = gb6_upload_wrapper.main(
        [*e2e_wrapper_args, "--interrupt-after", "3", "--output-log", str(gb6_logs / "upload_run1.json")],
        injected_bucket=bucket,
    )
    capsys.readouterr()
    assert rc1 == 2
    rc2 = gb6_upload_wrapper.main(
        [*e2e_wrapper_args, "--output-log", str(gb6_logs / "upload_run2.json")],
        injected_bucket=bucket,
    )
    captured = capsys.readouterr()
    assert rc2 == 0, f"gb6_upload_wrapper Run 2 failed: {captured.err}"
    assert check_gb6.main([
        "--input-dir", str(gb6_logs),
        "--output", str(gates_dir / "05_G-B6.json"),
    ]) == 0

    # 4. Real G-C2 & D7 CLIs with real full-fit `derive_run_key`s
    real_ff_rk = derive_run_key(live_cohort, "full_fit", "7" * 64)
    real_d7_rk = derive_run_key(live_cohort, "full_fit", "8" * 64)
    gc2_dir = build_gc2_d7_fixture(
        tmp_path / "e2e_gc2",
        aliases=V3_REQUIRED_ALIASES,
        card_id="704",
        live_sha=head,
        cohort_id=live_cohort,
        run_key=real_ff_rk,
    )
    rc_gc2 = check_gc2_d7.main([
        "--input-dir", str(gc2_dir),
        "--gate", "G-C2",
        "--output", str(gates_dir / "07_G-C2.json"),
    ])

    d7_dir = build_gc2_d7_fixture(
        tmp_path / "e2e_d7",
        aliases=D7_REQUIRED_NEW_ALIASES,
        card_id="726",
        live_sha=head,
        cohort_id=live_cohort,
        run_key=real_d7_rk,
    )
    rc_d7 = check_gc2_d7.main([
        "--input-dir", str(d7_dir),
        "--gate", "D7",
        "--output", str(gates_dir / "10_D7.json"),
    ])
    v3_merged = all_controller_blockers_merged(V3_REQUIRED_ALIASES)
    if v3_merged:
        assert rc_gc2 == 0
        assert rc_d7 == 0
    else:
        assert rc_gc2 == 1
        assert rc_d7 == 1

    # 5. Populate remaining gates (G-B2..G-B5, G-C3, G-C4, and Dec G-C1) with matching real keys
    for g_name, fn, rk in (
        ("G-B2", "01_G-B2.json", real_oof_rk),
        ("G-B3", "02_G-B3.json", real_oof_rk),
        ("G-B4", "03_G-B4.json", real_oof_rk),
        ("G-B5", "04_G-B5.json", real_oof_rk),
        ("G-C3", "08_G-C3.json", real_ff_rk),
        ("G-C4", "09_G-C4.json", real_ff_rk),
    ):
        _write_gate_file(gates_dir, fn, gate=g_name, live_sha=head, cohort_id=live_cohort, run_key=rk)
    _write_gate_file(
        gates_dir,
        "06_G-C1.json",
        gate="G-C1",
        live_sha=dec_sha,
        cohort_id=dec_cohort,
        run_key=derive_run_key(dec_cohort, "oof", "f" * 64),
        generated_at=(datetime.now(timezone.utc) - timedelta(days=9)).isoformat(),
    )

    if not v3_merged:
        # On pre-PR-#815 main, unverified G-C2/D7 MUST block report.main too!
        assert report.main([
            "--input-dir", str(gates_dir),
            "--gc1-sha", dec_sha,
            "--gc1-cohort", dec_cohort,
            "--output", str(tmp_path / "UNVERIFIED_REPORT.md"),
        ]) == 1
        # Swap in passing G-C2/D7 gate reports to also exercise report.main 11/11 PASS + mutation path on main.
        _write_gate_file(gates_dir, "07_G-C2.json", gate="G-C2", live_sha=head, cohort_id=live_cohort, run_key=real_ff_rk)
        _write_gate_file(gates_dir, "10_D7.json", gate="D7", live_sha=head, cohort_id=live_cohort, run_key=real_d7_rk)

    # 6. Merge via real `report.main` -> MUST PASS 11/11 with `part2_decidable=True`!
    out_md = tmp_path / "E2E_REPORT.md"
    out_sum = tmp_path / "e2e_summary.json"
    rc_rep = report.main([
        "--input-dir", str(gates_dir),
        "--gc1-sha", dec_sha,
        "--gc1-cohort", dec_cohort,
        "--output", str(out_md),
        "--summary-json", str(out_sum),
    ])
    assert rc_rep == 0
    summary = json.loads(out_sum.read_text(encoding="utf-8"))
    assert summary["overall_passed"] is True
    assert summary["part2_decidable"] is True
    assert summary["passed_count"] == 11
    assert summary["oof_run_key"] == real_oof_rk
    assert summary["full_fit_run_key"] == real_ff_rk
    assert summary["d7_run_key"] == real_d7_rk

    # 7. Mutate G-B6 cohort to a different rehearsal -> `report.main` MUST FAIL!
    gb6_fp = gates_dir / "05_G-B6.json"
    gb6_doc = json.loads(gb6_fp.read_text(encoding="utf-8"))
    gb6_doc["cohort_id"] = "stale-other-rehearsal-cohort"
    gb6_fp.write_text(json.dumps(gb6_doc), encoding="utf-8")
    rc_fail = report.main([
        "--input-dir", str(gates_dir),
        "--gc1-sha", dec_sha,
        "--gc1-cohort", dec_cohort,
        "--output", str(tmp_path / "FAIL_REPORT.md"),
    ])
    assert rc_fail == 1


# ---------------------------------------------------------------------------
# CR r3 F1: Isolated container staging test (real add_local_dir copy + subprocess PYTHONPATH)
# ---------------------------------------------------------------------------


def _run_staged_container_subprocess(
    stage_root: Path,
    *,
    fn_module: str,
    fn_name: str,
    payload: dict[str, Any],
) -> subprocess.CompletedProcess[str]:
    """Run the registered Modal container function in a subprocess with ONLY `stage_root` on PYTHONPATH."""
    import pickle

    payload_file = stage_root.parent / f"payload_{fn_name}.pkl"
    result_file = stage_root.parent / f"result_{fn_name}.pkl"
    payload_file.write_bytes(pickle.dumps(payload))
    if result_file.exists():
        result_file.unlink()

    driver = (
        "import importlib, pickle, sys\n"
        f"mod = importlib.import_module({fn_module!r})\n"
        "assert 'scripts.r33_colab.verify_publish' not in sys.modules, 'verify_publish must never import in container'\n"
        f"fn = getattr(mod, {fn_name!r})\n"
        f"with open({str(payload_file)!r}, 'rb') as fh: payload = pickle.load(fh)\n"
        "res = fn(payload)\n"
        f"with open({str(result_file)!r}, 'wb') as fh: pickle.dump(res, fh)\n"
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = str(stage_root)
    return subprocess.run(
        [sys.executable, "-c", driver],
        cwd=str(stage_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
    )


def test_cr_r3_f1_isolated_container_mounts_stage_and_drop_each_mount_fails(tmp_path: Path) -> None:
    """CR r3 F1: Fake `add_local_dir` actually copies files to a staged container root (+ `scripts`, NO `ml-controller/`),
    executes the registered function in a subprocess with ONLY that root as `PYTHONPATH`, and proves dropping
    ANY single mounted directory (`/root/services`, `/root/data/feature_registry`, `/root/app`) turns RED!
    """
    import pickle

    in_dir, expected_et, expected_16o = _build_real_tiny_artifacts_manifest(
        tmp_path / "f1_stage_in", est_cost=0.10
    )
    stage_root = tmp_path / "fake_modal_container_root"
    stage_root.mkdir(parents=True, exist_ok=True)
    # Modal auto-mounts `scripts` (NOT `ml-controller`, NOT `ml-service`).
    shutil.copytree(
        REPO_ROOT / "scripts",
        stage_root / "scripts",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache"),
    )

    staged_mounts: list[tuple[str, str]] = []
    registered_fns: list[tuple[str, str, str]] = []
    captured_payloads: list[dict[str, Any]] = []

    class _StagingModalImage:
        def __init__(self, image_id: str) -> None:
            self.image_id = image_id

        def env(self, _mapping: dict[str, str]) -> "_StagingModalImage":
            return self

        def add_local_dir(self, local_path: str, *, remote_path: str) -> "_StagingModalImage":
            staged_mounts.append((local_path, remote_path))
            rel = remote_path.removeprefix("/root/").lstrip("/")
            dst = stage_root / rel
            if dst.exists():
                shutil.rmtree(dst)
            shutil.copytree(
                local_path,
                dst,
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache"),
            )
            return self

    class _StagingModalApp:
        def __init__(self, name: str) -> None:
            self.name = name

        @contextmanager
        def run(self):
            yield

        def function(self, **kwargs: Any):
            def _dec(fn):
                fn_name = str(kwargs.get("name") or fn.__name__)
                registered_fns.append((fn_name, fn.__module__, fn.__name__))

                class _Handle:
                    def remote(self_inner, payload: dict[str, Any]) -> dict[str, Any]:
                        captured_payloads.append(payload)
                        proc = _run_staged_container_subprocess(
                            stage_root,
                            fn_module=fn.__module__,
                            fn_name=fn.__name__,
                            payload=payload,
                        )
                        if proc.returncode != 0:
                            raise RuntimeError(
                                f"staged_container_failed:rc={proc.returncode}:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
                            )
                        return pickle.loads((stage_root.parent / f"result_{fn.__name__}.pkl").read_bytes())

                return _Handle()

            return _dec

    class _StagingModalModule:
        class Image:
            @staticmethod
            def from_id(image_id: str) -> _StagingModalImage:
                return _StagingModalImage(image_id)

        def App(self, name: str) -> _StagingModalApp:
            return _StagingModalApp(name)

    out_dir = tmp_path / "f1_stage_out"
    receipt = run_ephemeral_modal_load(
        input_dir=in_dir,
        output_dir=out_dir,
        card_id="704",
        candidates=("ExtraTrees", "ExtraTrees_MKT16O"),
        repo_root=REPO_ROOT,
        modal_module=_StagingModalModule(),
    )

    # 1. Verify container isolation: NO `ml-controller` or `ml-service` directory exists in staged container!
    assert not (stage_root / "ml-controller").exists()
    assert not (stage_root / "ml-service").exists()
    remote_paths = [rp for _, rp in staged_mounts]
    assert remote_paths == ["/root/services", "/root/data/feature_registry", "/root/app"]
    assert all(mod == "scripts.r33_colab.rehearsal.modal_container_worker" for _, mod, _ in registered_fns)

    # 2. Verify forward predictions matched bit-for-bit inside the isolated container!
    et_fwd = json.loads((out_dir / "modal_forward" / "ExtraTrees.json").read_text(encoding="utf-8"))
    et16_fwd = json.loads((out_dir / "modal_forward" / "ExtraTrees_MKT16O.json").read_text(encoding="utf-8"))
    np.testing.assert_allclose(et_fwd["raw_scores"], expected_et, rtol=0.0, atol=1e-12)
    np.testing.assert_allclose(et16_fwd["raw_scores"], expected_16o, rtol=0.0, atol=1e-12)
    assert receipt["receipts"]["ExtraTrees_MKT16O"]["invariants"]["official_flow_block_present"] is True

    # 3. Mutation: drop EACH mounted directory one at a time -> isolated container subprocess MUST turn RED!
    cpu_mod, cpu_fn = registered_fns[0][1], registered_fns[0][2]
    sample_payload = captured_payloads[0]
    for _local, remote_path in staged_mounts:
        rel = remote_path.removeprefix("/root/").lstrip("/")
        mut_stage = tmp_path / f"mut_drop_{rel.replace('/', '_')}"
        shutil.copytree(stage_root, mut_stage)
        shutil.rmtree(mut_stage / rel)
        proc = _run_staged_container_subprocess(
            mut_stage,
            fn_module=cpu_mod,
            fn_name=cpu_fn,
            payload=sample_payload,
        )
        assert proc.returncode != 0, f"Dropping mount {remote_path} MUST fail in isolated container!"


# ---------------------------------------------------------------------------
# CR r3 F2: Real V3 invariant extraction (`artifact_variant_metadata`, `market_conditioner`) & mutations
# ---------------------------------------------------------------------------


def test_cr_r3_f2_v3_invariants_real_metadata_pass_and_mutations_fail() -> None:
    """CR r3 F2: Verify real `artifact_variant_metadata` & `market_conditioner` schemas pass `_check_v3_type_invariants`,
    while fabricated legacy keys (`rg_universe_complete`, `transform_receipt`, `label_known_dates_verified`,
    `official_flow_block_present`) and broken real fields ALL FAIL RED!
    """
    from app import serving_resolver
    from app.formal_feature_contract import FEATURES131
    from app.market_conditioner import arm_feature_names
    from app.market_conditioner_release import artifact_conditioner_metadata
    from app.variant_challengers import artifact_variant_metadata

    expected_image_id = resolve_verified_image_id(repo_root=REPO_ROOT)

    def _wrap_receipt(alias: str, invariants: dict[str, Any], *, weights_only: bool | None = None) -> dict[str, Any]:
        return {
            "alias": alias,
            "loaded_ok": True,
            "ephemeral_only": True,
            "deployed": False,
            "image_id": expected_image_id,
            "weights_only_loaded": weights_only,
            "invariants": invariants,
        }

    # 1. Real `artifact_variant_metadata` for LightGBM_NOTECH, LightGBM_CHIPFUND, LightGBM_H20, MASTER_RESID3.
    variant_cases = [
        (
            "LightGBM_NOTECH",
            "LightGBM",
            "notech",
            "market_block:mkt16+feature_pool:notech38+daily_rank_gauss",
            [
                {"transform": "market_block:mkt16", "arm": "mkt16", "rows_in": 120, "rows_out": 120},
                {"transform": "feature_pool:notech38", "pool": "notech38"},
                {"transform": "daily_rank_gauss", "rows_in": 120, "rows_out": 120},
            ],
        ),
        (
            "LightGBM_CHIPFUND",
            "LightGBM",
            "chipfund",
            "market_block:mkt16+feature_pool:chipfund21+daily_rank_gauss",
            [
                {"transform": "market_block:mkt16", "arm": "mkt16", "rows_in": 120, "rows_out": 120},
                {"transform": "feature_pool:chipfund21", "pool": "chipfund21"},
                {"transform": "daily_rank_gauss", "rows_in": 120, "rows_out": 120},
            ],
        ),
        (
            "LightGBM_H20",
            "LightGBM",
            "h20",
            "label_horizon:20+market_block:mkt16+feature_pool:all131+daily_rank_gauss",
            [
                {
                    "transform": "label_horizon:20",
                    "horizon": 20,
                    "rows_in": 120,
                    "rows_out": 110,
                    "label_known_date_max": "2026-12-04",
                },
                {"transform": "market_block:mkt16", "arm": "mkt16", "rows_in": 110, "rows_out": 110},
                {"transform": "feature_pool:all131", "pool": "all131"},
                {"transform": "daily_rank_gauss", "rows_in": 110, "rows_out": 110},
            ],
        ),
    ]

    for alias, base, var, tx, step_receipts in variant_cases:
        vc_block = artifact_variant_metadata({
            "alias": alias,
            "model": base,
            "variant": var,
            "data_transform": tx,
            "receipt": {
                "transform": tx,
                "steps": tx.split("+"),
                "rows_in": 120,
                "rows_out": 110,
                "step_receipts": step_receipts,
            },
        })
        meta = {
            "model_name": alias,
            "target_semantic_version": serving_resolver.LABEL_SCHEMA_VERSION,
            "variant_challenger": vc_block,
        }
        inv = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias=alias,
            model_obj=None,
            checkpoint_payload=None,
            metadata=meta,
            weights_only_loaded=None,
            feature_count_loaded=52,
            fixture_payload={},
            base_family=base,
            rg_universe_complete_verified=True,
        )
        errs = check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec(alias),
            _wrap_receipt(alias, inv),
            expected_image_id=expected_image_id,
        )
        if all_controller_blockers_merged((alias,)):
            assert errs == [], f"{alias} with real artifact_variant_metadata must pass, got {errs}"
        else:
            assert f"controller_metadata_unverified:challenger_not_in_controller_roster:{alias}" in errs
            assert f"serving_artifact_unverified:model_not_in_serving_resolver_servable_models:{alias}" in errs
            assert all(e.startswith(("controller_metadata_unverified:", "serving_artifact_unverified:")) for e in errs)

        # Mutation A: serving RG check NOT verified -> MUST FAIL `rg_universe_incomplete`!
        inv_no_rg = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias=alias,
            model_obj=None,
            checkpoint_payload=None,
            metadata={**meta, "rg_universe_complete": True},  # fabricated metadata key must be IGNORED!
            weights_only_loaded=None,
            feature_count_loaded=52,
            fixture_payload={},
            base_family=base,
            rg_universe_complete_verified=None,
        )
        errs_no_rg = check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec(alias),
            _wrap_receipt(alias, inv_no_rg),
            expected_image_id=expected_image_id,
        )
        assert "rg_universe_incomplete" in errs_no_rg

        # Mutation B: drop `daily_rank_gauss` from step_receipts -> MUST FAIL `rg_transform_receipt_unverified`!
        bad_meta = {
            "model_name": alias,
            "variant_challenger": {
                **vc_block,
                "receipt": {**vc_block["receipt"], "step_receipts": step_receipts[:-1]},
            },
        }
        inv_bad_steps = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias=alias,
            model_obj=None,
            checkpoint_payload=None,
            metadata=bad_meta,
            weights_only_loaded=None,
            feature_count_loaded=52,
            fixture_payload={},
            base_family=base,
            rg_universe_complete_verified=True,
        )
        errs_bad_steps = check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec(alias),
            _wrap_receipt(alias, inv_bad_steps),
            expected_image_id=expected_image_id,
        )
        assert "rg_transform_receipt_unverified" in errs_bad_steps

    # 2. H20-specific mutations: wrong horizon (5) & missing `label_known_date_max` MUST FAIL!
    h20_alias, h20_base, h20_var, h20_tx, h20_steps = variant_cases[2]
    bad_h20_horizon_steps = [{**h20_steps[0], "horizon": 5}, *h20_steps[1:]]
    bad_h20_meta = {
        "model_name": h20_alias,
        "variant_challenger": artifact_variant_metadata({
            "alias": h20_alias,
            "model": h20_base,
            "variant": h20_var,
            "data_transform": h20_tx,
            "receipt": {"transform": h20_tx, "rows_out": 110, "step_receipts": bad_h20_horizon_steps},
        }),
    }
    inv_bad_h = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
        alias=h20_alias,
        model_obj=None,
        checkpoint_payload=None,
        metadata=bad_h20_meta,
        weights_only_loaded=None,
        feature_count_loaded=145,
        fixture_payload={},
        base_family="LightGBM",
        rg_universe_complete_verified=True,
    )
    errs_bad_h = check_gc2_d7._check_v3_type_invariants(
        resolve_model_type_spec("LightGBM_H20"),
        _wrap_receipt("LightGBM_H20", inv_bad_h),
        expected_image_id=expected_image_id,
    )
    assert any("h20_label_horizon_invalid:5" in e for e in errs_bad_h)

    bad_h20_lkd_steps = [{**h20_steps[0], "label_known_date_max": None}, *h20_steps[1:]]
    bad_h20_lkd_meta = {
        "model_name": h20_alias,
        "variant_challenger": artifact_variant_metadata({
            "alias": h20_alias,
            "model": h20_base,
            "variant": h20_var,
            "data_transform": h20_tx,
            "receipt": {"transform": h20_tx, "rows_out": 110, "step_receipts": bad_h20_lkd_steps},
        }),
    }
    inv_bad_lkd = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
        alias=h20_alias,
        model_obj=None,
        checkpoint_payload=None,
        metadata=bad_h20_lkd_meta,
        weights_only_loaded=None,
        feature_count_loaded=145,
        fixture_payload={},
        base_family="LightGBM",
        rg_universe_complete_verified=True,
    )
    errs_bad_lkd = check_gc2_d7._check_v3_type_invariants(
        resolve_model_type_spec("LightGBM_H20"),
        _wrap_receipt("LightGBM_H20", inv_bad_lkd),
        expected_image_id=expected_image_id,
    )
    assert "h20_label_known_dates_unverified" in errs_bad_lkd

    # 3. Fabricated legacy metadata keys ONLY (without real `variant_challenger`) MUST FAIL ALL H20/RG checks!
    fake_legacy_h20_meta = {
        "model_name": "LightGBM_H20",
        "transform_receipt": {"ok": True},
        "rg_universe_complete": True,
        "label_horizon_days": 20,
        "label_known_dates_verified": True,
    }
    inv_fake_h20 = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
        alias="LightGBM_H20",
        model_obj=None,
        checkpoint_payload=None,
        metadata=fake_legacy_h20_meta,
        weights_only_loaded=None,
        feature_count_loaded=145,
        fixture_payload={},
        base_family="LightGBM",
        rg_universe_complete_verified=None,
    )
    errs_fake_h20 = check_gc2_d7._check_v3_type_invariants(
        resolve_model_type_spec("LightGBM_H20"),
        _wrap_receipt("LightGBM_H20", inv_fake_h20),
        expected_image_id=expected_image_id,
    )
    assert "rg_transform_receipt_unverified" in errs_fake_h20
    assert "rg_universe_incomplete" in errs_fake_h20
    assert "h20_label_horizon_invalid:None" in errs_fake_h20
    assert "h20_label_known_dates_unverified" in errs_fake_h20

    # 4. Official flow: real `mkt16o` (145) & `mkt18o` (147) pass; real `artifact_conditioner_metadata` of `mkt16` fails!
    mkt16_names = arm_feature_names("mkt16")
    mkt16_sha = hashlib.sha256(json.dumps(mkt16_names, separators=(",", ":")).encode("utf-8")).hexdigest()
    real_mkt16_mc = artifact_conditioner_metadata({
        "alias": "ExtraTrees_MKT16",
        "model": "ExtraTrees",
        "arm": "mkt16",
        "receipt": {"arm": "mkt16", "feature_names_sha256": mkt16_sha},
    })
    # Passing non-official `mkt16` into `ExtraTrees_MKT16O` check MUST FAIL `official_flow_block_missing`!
    inv_non_official = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
        alias="ExtraTrees_MKT16O",
        model_obj=None,
        checkpoint_payload=None,
        metadata={"model_name": "ExtraTrees_MKT16O", "feature_names": mkt16_names, "market_conditioner": real_mkt16_mc},
        weights_only_loaded=None,
        feature_count_loaded=145,
        fixture_payload={},
    )
    errs_non_official = check_gc2_d7._check_v3_type_invariants(
        resolve_model_type_spec("ExtraTrees_MKT16O"),
        _wrap_receipt("ExtraTrees_MKT16O", inv_non_official),
        expected_image_id=expected_image_id,
    )
    assert "official_flow_block_missing" in errs_non_official

    # Valid `mkt16o` (145) and `mkt18o` (147) using exact `artifact_conditioner_metadata` schema -> PASS!
    mkt16o_names = [
        "foreign_net_5d_market_official"
        if c == "foreign_net_5d_market"
        else ("foreign_consecutive_sell_official" if c == "foreign_consecutive_sell" else c)
        for c in mkt16_names
    ]
    mkt18o_names = [*mkt16o_names, "us_hy_proxy_chg_5d", "us_hy_proxy_chg_20d"]
    assert len(mkt16o_names) == 145 and len(mkt18o_names) == 147
    for alias, arm, names in (
        ("ExtraTrees_MKT16O", "mkt16o", mkt16o_names),
        ("ExtraTrees_MKT18O", "mkt18o", mkt18o_names),
    ):
        n_sha = hashlib.sha256(json.dumps(names, separators=(",", ":")).encode("utf-8")).hexdigest()
        mc_meta = {
            "model_name": alias,
            "target_semantic_version": serving_resolver.LABEL_SCHEMA_VERSION,
            "feature_names": names,
            "market_conditioner": {
                "schema_version": "market-conditioner-artifact-v1",
                "alias": alias,
                "base_model": "ExtraTrees",
                "arm": arm,
                "release_mode": "market_conditioner_ablation_v1",
                "feature_names": names,
                "receipt": {"arm": arm, "feature_names_sha256": n_sha},
            },
        }
        inv_ok = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias=alias,
            model_obj=None,
            checkpoint_payload=None,
            metadata=mc_meta,
            weights_only_loaded=None,
            feature_count_loaded=len(names),
            fixture_payload={},
        )
        errs_of = check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec(alias),
            _wrap_receipt(alias, inv_ok),
            expected_image_id=expected_image_id,
        )
        if all_controller_blockers_merged((alias,)):
            assert errs_of == []
        else:
            assert f"controller_metadata_unverified:challenger_not_in_controller_roster:{alias}" in errs_of
            assert f"serving_artifact_unverified:model_not_in_serving_resolver_servable_models:{alias}" in errs_of
            assert all(
                e.startswith(("controller_metadata_unverified:", "serving_artifact_unverified:")) for e in errs_of
            )

        # Mutation: tamper feature_names_sha256 -> FAIL `official_flow_block_missing`!
        tampered = json.loads(json.dumps(mc_meta))
        tampered["market_conditioner"]["receipt"]["feature_names_sha256"] = "0" * 64
        inv_tamp = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias=alias,
            model_obj=None,
            checkpoint_payload=None,
            metadata=tampered,
            weights_only_loaded=None,
            feature_count_loaded=len(names),
            fixture_payload={},
        )
        assert "official_flow_block_missing" in check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec(alias),
            _wrap_receipt(alias, inv_tamp),
            expected_image_id=expected_image_id,
        )

    # Fabricated legacy official_flow keys ONLY -> MUST FAIL `official_flow_block_missing`!
    inv_fake_of = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
        alias="ExtraTrees_MKT16O",
        model_obj=None,
        checkpoint_payload=None,
        metadata={
            "model_name": "ExtraTrees_MKT16O",
            "feature_names": [*list(FEATURES131), *[f"oflow_{i}" for i in range(14)]],
            "market_blocks": ["mkt16", "official_flow"],
            "official_flow_block_present": True,
        },
        weights_only_loaded=None,
        feature_count_loaded=145,
        fixture_payload={},
    )
    assert "official_flow_block_missing" in check_gc2_d7._check_v3_type_invariants(
        resolve_model_type_spec("ExtraTrees_MKT16O"),
        _wrap_receipt("ExtraTrees_MKT16O", inv_fake_of),
        expected_image_id=expected_image_id,
    )

    # 5. ModernNCA: fake `metadata.rg_universe_complete=True` MUST BE IGNORED when serving didn't verify it!
    inv_nca_unverified = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
        alias="ModernNCA",
        model_obj=None,
        checkpoint_payload={"seeds": [{"x_bank": np.zeros((8192, 4), dtype=np.float32)}], "bank_sha256": "a" * 64},
        metadata={"model_name": "ModernNCA", "rg_universe_complete": True},
        weights_only_loaded=True,
        feature_count_loaded=4,
        fixture_payload={},
        base_family="ModernNCA",
        rg_universe_complete_verified=None,
    )
    assert "modernnca_rg_universe_incomplete" in check_gc2_d7._check_v3_type_invariants(
        resolve_model_type_spec("ModernNCA"),
        _wrap_receipt("ModernNCA", inv_nca_unverified, weights_only=True),
        expected_image_id=expected_image_id,
    )

    # 6. MASTER_RESID3 with real `artifact_variant_metadata` + complete PR #815 MASTER fields -> PASS when merged (CR r5 F1)!
    master_resid3_vc = artifact_variant_metadata({
        "alias": "MASTER_RESID3",
        "model": "MASTER",
        "variant": "resid3",
        "data_transform": "label_resid3",
        "receipt": {"transform": "label_resid3", "rows_in": 200, "rows_out": 190},
    })
    inv_mr3 = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
        alias="MASTER_RESID3",
        model_obj=None,
        checkpoint_payload={"schema_version": "torch_master_v1", "target": "resid3"},
        metadata={
            "model_name": "MASTER_RESID3",
            "target_semantic_version": serving_resolver.LABEL_SCHEMA_VERSION,
            "artifact_schema": "torch_master_v1",
            "input_contract_version": "master-panel28-t20-v1",
            "channels": [f"ch_{i:02d}" for i in range(28)],
            "seq_len": 20,
            "gate_mode": "mkt16",
            "target": "resid3",
            "n_seeds": 3,
            "variant_challenger": master_resid3_vc,
        },
        weights_only_loaded=True,
        feature_count_loaded=28,
        fixture_payload={},
        history_sessions_loaded=20,
        base_family="MASTER",
    )
    errs_mr3 = check_gc2_d7._check_v3_type_invariants(
        resolve_model_type_spec("MASTER_RESID3"),
        _wrap_receipt("MASTER_RESID3", inv_mr3, weights_only=True),
        expected_image_id=expected_image_id,
    )
    if all_controller_blockers_merged(("MASTER_RESID3",)):
        assert errs_mr3 == []
    else:
        assert "master_resid3_variant_metadata_unverified" not in errs_mr3
        assert any(e.startswith("controller_metadata_unverified:") for e in errs_mr3)


def test_cr_r3_s1_report_help_documents_manual_gc1_required_fields() -> None:
    """CR r3 S1: `report.py --help` explicitly documents every required field of manually assembled G-C1 gate JSON."""
    help_text = report.build_parser().format_help()
    for token in (
        "G-C1",
        "schema_version",
        "generated_at",
        "live_sha",
        "cohort_id",
        "run_key",
        "--gc1-sha",
        "--gc1-cohort",
    ):
        assert token in help_text, f"Missing {token!r} in report.py --help"


# ---------------------------------------------------------------------------
# CR r4 F4 (report 7-fold & live_import), S2 (inferred first sentence), F6, F7, S1
# ---------------------------------------------------------------------------


def test_cr_r4_f4_report_enforces_7_folds_and_live_import_and_s2_inferred_verdict(tmp_path: Path) -> None:
    """CR r4 F4 + S2: `report.py` rejects G-B1/G-B3 != 7 folds or G-B1 roster_source != live_import;
    when G-B2 is `inferred` (manifest-only), first sentence explicitly states `含推論`.
    """
    # 1. G-B1 with expected_folds=3 -> MUST FAIL!
    d_gb1_3 = tmp_path / "r4_gb1_3folds"
    meta = _write_realistic_11_gates(d_gb1_3)
    gb1_fp = d_gb1_3 / "00_G-B1.json"
    doc = json.loads(gb1_fp.read_text(encoding="utf-8"))
    doc["gates"][0]["metrics"]["expected_folds"] = 3
    gb1_fp.write_text(json.dumps(doc), encoding="utf-8")
    sum1, _ = report.merge_gate_reports(
        input_dir=d_gb1_3,
        gc1_expected_sha=meta["dec_sha"],
        gc1_expected_cohort=meta["dec_cohort"],
    )
    assert sum1["overall_passed"] is False
    assert any("gb1_expected_folds_not_7" in e for e in sum1["errors"])

    # 2. G-B1 with roster_source="explicit_candidates" -> MUST FAIL!
    d_gb1_exp = tmp_path / "r4_gb1_explicit"
    meta = _write_realistic_11_gates(d_gb1_exp)
    gb1_fp = d_gb1_exp / "00_G-B1.json"
    doc = json.loads(gb1_fp.read_text(encoding="utf-8"))
    doc["gates"][0]["metrics"]["roster_source"] = "explicit_candidates"
    gb1_fp.write_text(json.dumps(doc), encoding="utf-8")
    sum2, _ = report.merge_gate_reports(
        input_dir=d_gb1_exp,
        gc1_expected_sha=meta["dec_sha"],
        gc1_expected_cohort=meta["dec_cohort"],
    )
    assert sum2["overall_passed"] is False
    assert any("gb1_roster_source_not_live_import" in e for e in sum2["errors"])

    # 3. G-B3 with windows_compared=3 -> MUST FAIL!
    d_gb3_3 = tmp_path / "r4_gb3_3folds"
    meta = _write_realistic_11_gates(d_gb3_3)
    gb3_fp = d_gb3_3 / "02_G-B3.json"
    doc = json.loads(gb3_fp.read_text(encoding="utf-8"))
    doc["gates"][0]["metrics"]["windows_compared"] = 3
    gb3_fp.write_text(json.dumps(doc), encoding="utf-8")
    sum3, _ = report.merge_gate_reports(
        input_dir=d_gb3_3,
        gc1_expected_sha=meta["dec_sha"],
        gc1_expected_cohort=meta["dec_cohort"],
    )
    assert sum3["overall_passed"] is False
    assert any("gb3_windows_compared_not_7" in e for e in sum3["errors"])

    # 4. S2: G-B2 passed with `evidence_level == EVIDENCE_INFERRED` (manifest-only) -> first line says `含推論`!
    d_inf = tmp_path / "r4_s2_inferred"
    meta = _write_realistic_11_gates(d_inf)
    gb2_fp = d_inf / "01_G-B2.json"
    doc = json.loads(gb2_fp.read_text(encoding="utf-8"))
    doc["gates"][0]["evidence_level"] = EVIDENCE_INFERRED
    gb2_fp.write_text(json.dumps(doc), encoding="utf-8")
    sum_inf, md_inf = report.merge_gate_reports(
        input_dir=d_inf,
        gc1_expected_sha=meta["dec_sha"],
        gc1_expected_cohort=meta["dec_cohort"],
    )
    assert sum_inf["overall_passed"] is True
    first_line = md_inf.splitlines()[0]
    assert "含推論" in first_line
    assert "G-B2" in first_line
    assert "各項實測證據達標" not in first_line


def test_cr_r4_f6_f7_expected_universe_required_and_variant_identity_strict() -> None:
    """CR r4 F6 & F7:
    - F6: `_resolve_expected_universe` fails closed when `expected_universe_symbols` is missing or `min_universe_size < len`.
    - F7: `MASTER_RESID3` without `variant_challenger` fails even if checkpoint has `target: resid3`;
          `LightGBM_NOTECH` trained with `CHIPFUND` transform fails; live `R33_VARIANT_CHALLENGER_BASE`
          (`LightGBM_NOETF`) delegates directly to controller `_variant_metadata_blocker`.
    """
    from app import serving_resolver
    from app.variant_challengers import artifact_variant_metadata

    expected_image_id = resolve_verified_image_id(repo_root=REPO_ROOT)

    def _wrap_receipt(alias: str, invariants: dict[str, Any], *, weights_only: bool | None = None) -> dict[str, Any]:
        return {
            "alias": alias,
            "loaded_ok": True,
            "ephemeral_only": True,
            "deployed": False,
            "image_id": expected_image_id,
            "weights_only_loaded": weights_only,
            "invariants": invariants,
        }

    # --- F6: missing expected_universe_symbols -> FAIL ---
    with pytest.raises(ValueError, match="serving_fixture_expected_universe_symbols_missing"):
        modal_container_worker._resolve_expected_universe(
            {"symbols": ["2330", "2317", "2454"]},
            {"symbols": ["2330", "2317", "2454"]},
            symbols=["2330", "2317", "2454"],
        )

    # --- F6: min_universe_size=1 < len(expected_universe_symbols) -> FAIL ---
    with pytest.raises(ValueError, match="serving_fixture_min_universe_size_below_expected"):
        modal_container_worker._resolve_expected_universe(
            {"expected_universe_symbols": ["2330", "2317", "2454"], "min_universe_size": 1},
            {},
            symbols=["2330", "2317", "2454"],
        )

    # Valid expected_universe_symbols + default or >= len min_universe_size -> PASS
    exp_syms, min_sz = modal_container_worker._resolve_expected_universe(
        {"expected_universe_symbols": ["2330", "2317", "2454"]},
        {},
        symbols=["2330", "2317", "2454"],
    )
    assert exp_syms == ["2330", "2317", "2454"] and min_sz == 3

    # --- F7 #1: MASTER_RESID3 with NO variant_challenger metadata (even with checkpoint target='resid3') -> FAIL! ---
    inv_mr3_missing_vc = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
        alias="MASTER_RESID3",
        model_obj=None,
        checkpoint_payload={"schema_version": "torch_master_v1", "target": "resid3"},
        metadata={
            "model_name": "MASTER_RESID3",
            "target_semantic_version": serving_resolver.LABEL_SCHEMA_VERSION,
            "artifact_schema": "torch_master_v1",
            "input_contract_version": "master-panel28-t20-v1",
        },
        weights_only_loaded=True,
        feature_count_loaded=28,
        fixture_payload={},
        history_sessions_loaded=20,
        base_family="MASTER",
    )
    errs_mr3 = check_gc2_d7._check_v3_type_invariants(
        resolve_model_type_spec("MASTER_RESID3"),
        _wrap_receipt("MASTER_RESID3", inv_mr3_missing_vc, weights_only=True),
        expected_image_id=expected_image_id,
    )
    assert "master_resid3_variant_metadata_unverified" in errs_mr3

    # --- F7 #2: LightGBM_NOTECH with CHIPFUND's transform (internally self-consistent!) -> MUST FAIL! ---
    chipfund_tx = "market_block:mkt16+feature_pool:chipfund21+daily_rank_gauss"
    chipfund_steps = [
        {"transform": "market_block:mkt16", "arm": "mkt16", "rows_in": 120, "rows_out": 120},
        {"transform": "feature_pool:chipfund21", "pool": "chipfund21"},
        {"transform": "daily_rank_gauss", "rows_in": 120, "rows_out": 120},
    ]
    for bad_variant in ("chipfund", "notech"):
        mismatched_vc = artifact_variant_metadata({
            "alias": "LightGBM_NOTECH",
            "model": "LightGBM",
            "variant": bad_variant,
            "data_transform": chipfund_tx,
            "receipt": {
                "transform": chipfund_tx,
                "steps": chipfund_tx.split("+"),
                "rows_in": 120,
                "rows_out": 120,
                "step_receipts": chipfund_steps,
            },
        })
        inv_swapped = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias="LightGBM_NOTECH",
            model_obj=None,
            checkpoint_payload=None,
            metadata={"model_name": "LightGBM_NOTECH", "variant_challenger": mismatched_vc},
            weights_only_loaded=None,
            feature_count_loaded=37,
            fixture_payload={},
            base_family="LightGBM",
            rg_universe_complete_verified=True,
        )
        errs_swapped = check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec("LightGBM_NOTECH"),
            _wrap_receipt("LightGBM_NOTECH", inv_swapped),
            expected_image_id=expected_image_id,
        )
        assert "rg_transform_receipt_unverified" in errs_swapped, (
            f"LightGBM_NOTECH with variant={bad_variant} & chipfund transform MUST fail!"
        )

    # --- F7 #3: Live roster alias (`LightGBM_NOETF`) delegates to controller `_variant_metadata_blocker` ---
    noetf_ok = {
        "model_name": "LightGBM_NOETF",
        "variant_challenger": artifact_variant_metadata({
            "alias": "LightGBM_NOETF",
            "model": "LightGBM",
            "variant": "noetf",
            "data_transform": "exclude_etf",
            "receipt": {"transform": "exclude_etf", "rows_out": 100},
        }),
    }
    ok_flag, _, _ = modal_container_worker._verify_variant_challenger_receipt(
        alias="LightGBM_NOETF",
        base_family="LightGBM",
        metadata=noetf_ok,
        require_rg_step=False,
    )
    assert ok_flag is True

    noetf_wrong_tx = {
        "model_name": "LightGBM_NOETF",
        "variant_challenger": artifact_variant_metadata({
            "alias": "LightGBM_NOETF",
            "model": "LightGBM",
            "variant": "noetf",
            "data_transform": "wrong_transform",
            "receipt": {"transform": "wrong_transform", "rows_out": 100},
        }),
    }
    bad_flag, _, _ = modal_container_worker._verify_variant_challenger_receipt(
        alias="LightGBM_NOETF",
        base_family="LightGBM",
        metadata=noetf_wrong_tx,
        require_rg_step=False,
    )
    assert bad_flag is False


def test_cr_r4_s1_gb_cli_helps_document_required_files_and_fields() -> None:
    """CR r4 S1: G-B1, G-B3, G-B4/G-B5, and modal_ephemeral_loader `--help` list required files & fields."""
    gb1_help = check_gb1.build_parser().format_help()
    for tok in ("run_meta.json", "expected_request_sha256", "run.json", "live_import"):
        assert tok in gb1_help

    gb3_help = check_gb3_gc4.build_parser().format_help()
    for tok in ("uninterrupted/run.json", "session_state.json", "used_grant_ids", "resume_audit.json", "pre_resume_outbox"):
        assert tok in gb3_help

    gb45_help = check_gb4_gb5.build_parser().format_help()
    for tok in ("gb4_cu_cap.json", "gb4_poller_offline.json", "gb5_auth_negative_evidence.json"):
        assert tok in gb45_help

    loader_help = modal_ephemeral_loader.build_parser().format_help()
    assert "expected_universe_symbols" in loader_help


# ---------------------------------------------------------------------------
# CR r5 F4: G-C2 calls live controller metadata blockers directly (no rule re-impl)
# ---------------------------------------------------------------------------


def test_cr_r5_f4_gc2_controller_metadata_blockers_reject_all_four_cases_and_unverified_cannot_pass(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r5 F4:
    1. LightGBM_NOETF without `variant_challenger` -> blocked (`identity`) -> FAIL.
    2. ExtraTrees_MKT16 without `market_conditioner` -> blocked (`identity`) -> FAIL.
    3. TabM_MKT9 without `market_conditioner` -> blocked (`identity`) -> FAIL.
    4. MASTER with `gate_mode: "none"`, `target: "resid3"` -> blocked (`config_contract`) when PR #815 merged,
       or `unverified` when `master_metadata_blocker` absent on main -> FAIL either way (NEVER PASS).
    5. ALSTM without `price_capture` -> blocked (`price_capture_binding`) -> FAIL.
    6. Missing blocker function (unmerged PR #815) -> marked `unverified`, G-C2 CANNOT PASS.
    """
    from services import active8_release_model_profiles as profiles

    expected_image_id = resolve_verified_image_id(repo_root=REPO_ROOT)

    def _wrap_receipt(alias: str, invariants: dict[str, Any], *, weights_only: bool | None = None) -> dict[str, Any]:
        return {
            "alias": alias,
            "loaded_ok": True,
            "ephemeral_only": True,
            "deployed": False,
            "image_id": expected_image_id,
            "weights_only_loaded": weights_only,
            "invariants": invariants,
        }

    # Positive baselines for live main models (real generated metadata -> controller blocker PASSES with 0 errors!).
    for ok_alias in ("LightGBM_NOETF", "ExtraTrees_MKT16", "TabM_MKT9", "ALSTM"):
        ok_meta = build_real_model_metadata(ok_alias)
        inv_ok = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias=ok_alias,
            model_obj=None,
            checkpoint_payload=None,
            metadata=ok_meta,
            weights_only_loaded=True if ok_alias in ("TabM_MKT9", "ALSTM") else None,
            feature_count_loaded=len(ok_meta.get("feature_names") or []) or None,
            fixture_payload={},
        )
        assert inv_ok["controller_metadata_check"]["status"] == "passed"
        assert (
            check_gc2_d7._check_v3_type_invariants(
                resolve_model_type_spec(ok_alias),
                _wrap_receipt(ok_alias, inv_ok),
                expected_image_id=expected_image_id,
            )
            == []
        )

    # Failure cases 1-3: LightGBM_NOETF without variant_challenger; ExtraTrees_MKT16 & TabM_MKT9 without market_conditioner.
    for alias, drop_key in (
        ("LightGBM_NOETF", "variant_challenger"),
        ("ExtraTrees_MKT16", "market_conditioner"),
        ("TabM_MKT9", "market_conditioner"),
    ):
        bad_meta = build_real_model_metadata(alias)
        bad_meta.pop(drop_key, None)
        inv_bad = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias=alias,
            model_obj=None,
            checkpoint_payload=None,
            metadata=bad_meta,
            weights_only_loaded=None,
            feature_count_loaded=131,
            fixture_payload={},
        )
        assert inv_bad["controller_metadata_check"]["status"] == "blocked"
        assert inv_bad["controller_metadata_check"]["blocker"] == "identity"
        errs = check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec(alias),
            _wrap_receipt(alias, inv_bad),
            expected_image_id=expected_image_id,
        )
        assert "controller_metadata_blocked:market_challenger_metadata_blocker:identity" in errs

        # End-to-end through check_gc2_d7 (stripping that key from release_receipts_bundle.json) -> MUST FAIL!
        gc2_dir = build_gc2_d7_fixture(tmp_path / f"f4_drop_{alias}", aliases=V3_REQUIRED_ALIASES, card_id="704")
        bundle_p = gc2_dir / "release_receipts_bundle.json"
        bundle = json.loads(bundle_p.read_text(encoding="utf-8"))
        bundle["receipts"][alias]["metadata"].pop(drop_key, None)
        bundle_p.write_text(json.dumps(bundle, sort_keys=True), encoding="utf-8")
        rep = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2")
        assert rep["overall_passed"] is False
        assert f"release_metadata_blocked:{alias}:market_challenger_metadata_blocker:identity" in rep["gates"][0]["reason"]

    # Failure case 4: MASTER with gate_mode="none", target="resid3" -> MUST FAIL!
    bad_master_meta = {
        "model_name": "MASTER",
        "artifact_schema": "torch_master_v1",
        "input_contract_version": "master-panel28-t20-v1",
        "channels": [f"ch_{i:02d}" for i in range(28)],
        "seq_len": 20,
        "gate_mode": "none",
        "target": "resid3",
        "n_seeds": 3,
    }
    inv_bad_master = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
        alias="MASTER",
        model_obj=None,
        checkpoint_payload={"schema_version": "torch_master_v1"},
        metadata=bad_master_meta,
        weights_only_loaded=True,
        feature_count_loaded=28,
        fixture_payload={},
        history_sessions_loaded=20,
        base_family="MASTER",
    )
    assert inv_bad_master.get("master_metadata_verified") is not True
    errs_bad_master = check_gc2_d7._check_v3_type_invariants(
        resolve_model_type_spec("MASTER"),
        _wrap_receipt("MASTER", inv_bad_master, weights_only=True),
        expected_image_id=expected_image_id,
    )
    if hasattr(profiles, "master_metadata_blocker"):
        assert inv_bad_master["controller_metadata_check"]["status"] == "blocked"
        assert inv_bad_master["controller_metadata_check"]["blocker"] == "config_contract"
        assert "controller_metadata_blocked:master_metadata_blocker:config_contract" in errs_bad_master
    else:
        assert inv_bad_master["controller_metadata_check"]["status"] == "unverified"
        assert "controller_metadata_unverified:blocker_function_not_merged:master_metadata_blocker" in errs_bad_master

    # Also verify full check_gc2_d7 catches bad MASTER gate_mode/target in release metadata!
    gc2_m_dir = build_gc2_d7_fixture(tmp_path / "f4_bad_master", aliases=V3_REQUIRED_ALIASES, card_id="704")
    b_m_path = gc2_m_dir / "release_receipts_bundle.json"
    b_m = json.loads(b_m_path.read_text(encoding="utf-8"))
    b_m["receipts"]["MASTER"]["metadata"]["gate_mode"] = "none"
    b_m["receipts"]["MASTER"]["metadata"]["target"] = "resid3"
    b_m_path.write_text(json.dumps(b_m, sort_keys=True), encoding="utf-8")
    rep_m = check_gc2_d7.check_gc2_d7(gc2_m_dir, gate="G-C2")
    assert rep_m["overall_passed"] is False
    if hasattr(profiles, "master_metadata_blocker"):
        assert "release_metadata_blocked:MASTER:master_metadata_blocker:config_contract" in rep_m["gates"][0]["reason"]
    else:
        assert "MASTER" in rep_m["gates"][0]["details"]["unverified_aliases"]

    # Failure case 5: ALSTM missing price_capture -> blocked by alstm_metadata_blocker -> FAIL!
    bad_alstm_meta = build_real_model_metadata("ALSTM")
    bad_alstm_meta.pop("price_capture", None)
    inv_bad_alstm = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
        alias="ALSTM",
        model_obj=None,
        checkpoint_payload=None,
        metadata=bad_alstm_meta,
        weights_only_loaded=True,
        feature_count_loaded=360,
        fixture_payload={},
        base_family="ALSTM",
    )
    assert inv_bad_alstm["controller_metadata_check"]["status"] == "blocked"
    assert inv_bad_alstm["controller_metadata_check"]["blocker"] == "price_capture_binding"
    assert "controller_metadata_blocked:alstm_metadata_blocker:price_capture_binding" in check_gc2_d7._check_v3_type_invariants(
        resolve_model_type_spec("ALSTM"),
        _wrap_receipt("ALSTM", inv_bad_alstm, weights_only=True),
        expected_image_id=expected_image_id,
    )

    # Failure case 6: Simulate missing blocker function (even when running on PR #815 / PR #808 tree) -> unverified -> G-C2 FAIL!
    monkeypatch.delattr(profiles, "modernnca_metadata_blocker", raising=False)
    unver_nca = modal_container_worker._run_controller_metadata_blocker(
        alias="ModernNCA",
        base_family="ModernNCA",
        metadata=build_real_model_metadata("ModernNCA"),
    )
    assert unver_nca["status"] == "unverified"
    assert unver_nca["reason"] == "blocker_function_not_merged:modernnca_metadata_blocker"
    gc2_unver_dir = build_gc2_d7_fixture(tmp_path / "f4_unverified_sim", aliases=V3_REQUIRED_ALIASES, card_id="704")
    rep_unver = check_gc2_d7.check_gc2_d7(gc2_unver_dir, gate="G-C2")
    assert rep_unver["overall_passed"] is False
    assert "ModernNCA" in rep_unver["gates"][0]["details"]["unverified_aliases"]


# ---------------------------------------------------------------------------
# Card #917 Item 1: G-C2 calls live `serving_resolver._artifact_block_reason` directly
# ---------------------------------------------------------------------------


def test_card917_gc2_serving_resolver_artifact_block_reason_checks_and_mutations(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Card #917 Item 1 / PR #802 S1:
    1. All merged V3 types pass live `serving_resolver._artifact_block_reason` cleanly with real
       generated metadata (`build_real_model_metadata`).
    2. Removing `target_semantic_version` -> G-C2 FAIL (both container receipt & release metadata!).
    3. Removing `feature_semantic_version` on formal feature models (`LightGBM`, `ExtraTrees`, `TabM`, `GNN`) -> G-C2 FAIL!
    4. Removing `graph_context` on `GNN` -> G-C2 FAIL!
    5. Removing `seq_len` (or `rank_ic_semantic_version` / `timexer`) on `TimeXer`, `PatchTST`, `iTransformer` -> G-C2 FAIL!
    6. Missing `serving_artifact_check` in receipt or missing `_artifact_block_reason` -> G-C2 FAIL!
    """
    from app import serving_resolver

    expected_image_id = resolve_verified_image_id(repo_root=REPO_ROOT)

    def _wrap_receipt(alias: str, invariants: dict[str, Any], *, weights_only: bool | None = None) -> dict[str, Any]:
        return {
            "alias": alias,
            "loaded_ok": True,
            "ephemeral_only": True,
            "deployed": False,
            "image_id": expected_image_id,
            "weights_only_loaded": weights_only,
            "invariants": invariants,
        }

    # 1. Every V3 alias currently in `serving_resolver.SERVABLE_MODELS` passes `_run_serving_artifact_block_reason` cleanly!
    servable_v3 = [a for a in V3_REQUIRED_ALIASES if a in serving_resolver.SERVABLE_MODELS]
    assert len(servable_v3) >= 11, f"Expected at least 11 servable V3 models, got {servable_v3}"
    for alias in servable_v3:
        meta = build_real_model_metadata(alias)
        sac = modal_container_worker._run_serving_artifact_block_reason(
            alias=alias,
            metadata=meta,
            artifact_filename=meta.get("artifact_path"),
            artifact_sha256=meta.get("checksum"),
        )
        assert sac["status"] == "passed", f"{alias} failed _artifact_block_reason: {sac}"
        assert sac["blocker"] is None

    # 2. Removing `target_semantic_version` MUST FAIL for EVERY servable model (container receipt + end-to-end G-C2)!
    for alias in ("LightGBM", "ALSTM", "TimeXer", "ExtraTrees_MKT16", "LightGBM_NOETF"):
        meta_no_tsv = build_real_model_metadata(alias)
        meta_no_tsv.pop("target_semantic_version", None)
        inv = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias=alias,
            model_obj=None,
            checkpoint_payload=None,
            metadata=meta_no_tsv,
            weights_only_loaded=True if alias in ("ALSTM", "TimeXer") else None,
            feature_count_loaded=131,
            fixture_payload={},
        )
        assert inv["serving_artifact_check"]["status"] == "blocked"
        assert "artifact_target_semantic_missing" in str(inv["serving_artifact_check"]["blocker"])
        errs = check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec(alias),
            _wrap_receipt(alias, inv, weights_only=True if alias in ("ALSTM", "TimeXer") else None),
            expected_image_id=expected_image_id,
        )
        assert any(e.startswith("serving_artifact_blocked:artifact_target_semantic_missing") for e in errs), (
            f"{alias} missing target_semantic_version must fail _check_v3_type_invariants, got {errs}"
        )

    # End-to-end check_gc2_d7: missing `target_semantic_version` in release_receipts_bundle.json -> G-C2 FAIL!
    gc2_tsv = build_gc2_d7_fixture(tmp_path / "c917_drop_tsv", aliases=V3_REQUIRED_ALIASES, card_id="704")
    b_tsv_p = gc2_tsv / "release_receipts_bundle.json"
    b_tsv = json.loads(b_tsv_p.read_text(encoding="utf-8"))
    b_tsv["receipts"]["LightGBM"]["metadata"].pop("target_semantic_version", None)
    b_tsv_p.write_text(json.dumps(b_tsv, sort_keys=True), encoding="utf-8")
    rep_tsv = check_gc2_d7.check_gc2_d7(gc2_tsv, gate="G-C2")
    assert rep_tsv["overall_passed"] is False
    assert "release_serving_artifact_blocked:LightGBM:artifact_target_semantic_missing" in rep_tsv["gates"][0]["reason"]

    # End-to-end check_gc2_d7: missing `target_semantic_version` on modal_load_receipts.json receipt -> G-C2 FAIL!
    gc2_tsv_rec = build_gc2_d7_fixture(tmp_path / "c917_drop_tsv_rec", aliases=V3_REQUIRED_ALIASES, card_id="704")
    r_p = gc2_tsv_rec / "modal_load_receipts.json"
    r_doc = json.loads(r_p.read_text(encoding="utf-8"))
    bad_lgbm = build_real_model_metadata("LightGBM")
    bad_lgbm.pop("target_semantic_version", None)
    r_doc["receipts"]["LightGBM"]["invariants"]["serving_artifact_check"] = (
        modal_container_worker._run_serving_artifact_block_reason(alias="LightGBM", metadata=bad_lgbm)
    )
    r_p.write_text(json.dumps(r_doc, sort_keys=True), encoding="utf-8")
    rep_tsv_rec = check_gc2_d7.check_gc2_d7(gc2_tsv_rec, gate="G-C2")
    assert rep_tsv_rec["overall_passed"] is False
    assert any(
        e.startswith("serving_artifact_blocked:artifact_target_semantic_missing")
        for e in rep_tsv_rec["gates"][0]["details"]["invariant_failures"]["LightGBM"]
    )

    # 3. Removing `feature_semantic_version` on LightGBM/ExtraTrees/TabM/GNN -> MUST FAIL!
    for f_alias in ("LightGBM", "ExtraTrees", "TabM", "GNN"):
        bad_f = build_real_model_metadata(f_alias)
        bad_f.pop("feature_semantic_version", None)
        inv_f = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias=f_alias,
            model_obj=None,
            checkpoint_payload=None,
            metadata=bad_f,
            weights_only_loaded=True if f_alias in ("TabM", "GNN") else None,
            feature_count_loaded=131,
            fixture_payload={},
        )
        assert inv_f["serving_artifact_check"]["status"] == "blocked"
        assert "artifact_feature_semantic_missing" in str(inv_f["serving_artifact_check"]["blocker"])
        errs_f = check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec(f_alias),
            _wrap_receipt(f_alias, inv_f),
            expected_image_id=expected_image_id,
        )
        assert any(e.startswith("serving_artifact_blocked:artifact_feature_semantic_missing") for e in errs_f)

    # 4. Removing `graph_context` on GNN -> MUST FAIL!
    bad_gnn = build_real_model_metadata("GNN")
    bad_gnn.pop("graph_context", None)
    inv_gnn = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
        alias="GNN",
        model_obj=None,
        checkpoint_payload=None,
        metadata=bad_gnn,
        weights_only_loaded=True,
        feature_count_loaded=131,
        fixture_payload={},
    )
    assert inv_gnn["serving_artifact_check"]["status"] == "blocked"
    assert "artifact_gnn_graph_semantic_missing" in str(inv_gnn["serving_artifact_check"]["blocker"])
    errs_gnn = check_gc2_d7._check_v3_type_invariants(
        resolve_model_type_spec("GNN"),
        _wrap_receipt("GNN", inv_gnn, weights_only=True),
        expected_image_id=expected_image_id,
    )
    assert any(e.startswith("serving_artifact_blocked:artifact_gnn_graph_semantic_missing") for e in errs_gnn)

    # 5. Removing `seq_len` on TimeXer / PatchTST / iTransformer -> MUST FAIL!
    for seq_alias in ("TimeXer", "PatchTST", "iTransformer"):
        bad_seq = build_real_model_metadata(seq_alias)
        bad_seq.pop("seq_len", None)
        inv_seq = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias=seq_alias,
            model_obj=None,
            checkpoint_payload=None,
            metadata=bad_seq,
            weights_only_loaded=True if seq_alias == "TimeXer" else None,
            feature_count_loaded=None,
            fixture_payload={},
        )
        assert inv_seq["serving_artifact_check"]["status"] == "blocked"
        assert inv_seq["serving_artifact_check"]["blocker"] == "artifact_sequence_contract_missing_or_invalid"
        errs_seq = check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec(seq_alias),
            _wrap_receipt(seq_alias, inv_seq),
            expected_image_id=expected_image_id,
        )
        assert "serving_artifact_blocked:artifact_sequence_contract_missing_or_invalid" in errs_seq

    # 6. Missing `serving_artifact_check` key in receipt -> FAIL (`serving_artifact_check_missing`)!
    gc2_miss_sac = build_gc2_d7_fixture(tmp_path / "c917_miss_sac", aliases=V3_REQUIRED_ALIASES, card_id="704")
    r_miss_p = gc2_miss_sac / "modal_load_receipts.json"
    r_miss_doc = json.loads(r_miss_p.read_text(encoding="utf-8"))
    r_miss_doc["receipts"]["LightGBM"]["invariants"].pop("serving_artifact_check", None)
    r_miss_p.write_text(json.dumps(r_miss_doc, sort_keys=True), encoding="utf-8")
    rep_miss_sac = check_gc2_d7.check_gc2_d7(gc2_miss_sac, gate="G-C2")
    assert rep_miss_sac["overall_passed"] is False
    assert "serving_artifact_check_missing" in rep_miss_sac["gates"][0]["details"]["invariant_failures"]["LightGBM"]

    # 7. Simulate missing `_artifact_block_reason` -> status == "unverified" -> G-C2 FAIL!
    monkeypatch.delattr(serving_resolver, "_artifact_block_reason", raising=False)
    unver_sac = modal_container_worker._run_serving_artifact_block_reason(
        alias="LightGBM",
        metadata=build_real_model_metadata("LightGBM"),
    )
    assert unver_sac["status"] == "unverified"
    assert unver_sac["reason"] == "blocker_function_not_merged:_artifact_block_reason"
    gc2_unver_sac = build_gc2_d7_fixture(tmp_path / "c917_unver_sac", aliases=V3_REQUIRED_ALIASES, card_id="704")
    rep_unver_sac = check_gc2_d7.check_gc2_d7(gc2_unver_sac, gate="G-C2")
    assert rep_unver_sac["overall_passed"] is False
    assert "LightGBM" in rep_unver_sac["gates"][0]["details"]["unverified_aliases"]


def test_card917_cr_r1_f4_servable_models_import_error_and_s5_wrong_extension(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r1 F4 (#1, #2, #3) + S5:
    Protections that remain active even after ALL 19 V3 models are merged to `main`:
    1. F4 #1: Removing `LightGBM` from `serving_resolver.SERVABLE_MODELS` -> `_run_serving_artifact_block_reason`
       returns `status="unverified"`, NEVER `"passed"`.
    2. F4 #2: Receipt-side `serving_artifact_check.status == "unverified"` MUST FAIL `_check_v3_type_invariants`
       AND end-to-end `check_gc2_d7` (both receipt-side and release-side!).
    3. F4 #3: Raising `ImportError` inside `serving_resolver._artifact_block_reason` -> `status="unverified"`
       (NOT `"passed"`) and end-to-end `check_gc2_d7` FAILS with alias in `unverified_aliases`.
    4. S5: Wrong artifact extension (`.pkl`) when `ALLOWED_ARTIFACT_EXTENSIONS` is present -> `status="blocked"`
       (`artifact_extension_pkl_expected_...`) and `_check_v3_type_invariants` FAILS!
    """
    from app import serving_resolver

    expected_image_id = resolve_verified_image_id(repo_root=REPO_ROOT)

    def _wrap_receipt(alias: str, invariants: dict[str, Any]) -> dict[str, Any]:
        return {
            "alias": alias,
            "loaded_ok": True,
            "ephemeral_only": True,
            "deployed": False,
            "image_id": expected_image_id,
            "invariants": invariants,
        }

    # --- F4 #1 & #2: Remove `LightGBM` from SERVABLE_MODELS (even on `main` where all 19 are merged!) ---
    lgbm_meta = build_real_model_metadata("LightGBM")
    shrunk_servable = frozenset(m for m in serving_resolver.SERVABLE_MODELS if m != "LightGBM")
    with monkeypatch.context() as mp:
        mp.setattr(serving_resolver, "SERVABLE_MODELS", shrunk_servable)
        sac_unver = modal_container_worker._run_serving_artifact_block_reason(
            alias="LightGBM",
            metadata=lgbm_meta,
            artifact_filename=lgbm_meta["artifact_path"],
            artifact_sha256=lgbm_meta["checksum"],
        )
        assert sac_unver["status"] == "unverified"
        assert sac_unver["blocker"] == "model_not_in_servable_models"
        assert "model_not_in_serving_resolver_servable_models:LightGBM" in str(sac_unver["reason"])

        # Receipt-side `_check_v3_type_invariants` MUST fail on `serving_artifact_unverified:`!
        inv_unver = modal_ephemeral_loader._extract_v3_invariants_from_loaded(
            alias="LightGBM",
            model_obj=None,
            checkpoint_payload=None,
            metadata=lgbm_meta,
            weights_only_loaded=None,
            feature_count_loaded=131,
            fixture_payload={},
        )
        errs_rec = check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec("LightGBM"),
            _wrap_receipt("LightGBM", inv_unver),
            expected_image_id=expected_image_id,
        )
        assert any(e.startswith("serving_artifact_unverified:") for e in errs_rec), (
            f"Expected serving_artifact_unverified on receipt side, got {errs_rec}"
        )

        # End-to-end check_gc2_d7: BOTH receipt-side AND release-side MUST fail on `unverified`!
        gc2_dir = build_gc2_d7_fixture(tmp_path / "f4_not_servable", aliases=V3_REQUIRED_ALIASES, card_id="704")
        rep = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2")
        assert rep["overall_passed"] is False
        gate = rep["gates"][0]
        assert "LightGBM" in gate["details"]["unverified_aliases"]
        assert any(
            e.startswith("serving_artifact_unverified:")
            for e in gate["details"]["invariant_failures"].get("LightGBM", ())
        )
        assert "release_serving_artifact_unverified:LightGBM:" in gate["reason"]

    # Also test receipt-side `unverified` in isolation (release bundle is completely valid, ONLY receipt is unverified)!
    gc2_rec_only = build_gc2_d7_fixture(tmp_path / "f4_rec_only_unver", aliases=V3_REQUIRED_ALIASES, card_id="704")
    rec_p = gc2_rec_only / "modal_load_receipts.json"
    rec_doc = json.loads(rec_p.read_text(encoding="utf-8"))
    rec_doc["receipts"]["LightGBM"]["invariants"]["serving_artifact_check"] = {
        "status": "unverified",
        "blocker_fn": "_artifact_block_reason",
        "blocker": "model_not_in_servable_models",
        "reason": "model_not_in_serving_resolver_servable_models:LightGBM",
    }
    rec_p.write_text(json.dumps(rec_doc, sort_keys=True), encoding="utf-8")
    rep_rec_only = check_gc2_d7.check_gc2_d7(gc2_rec_only, gate="G-C2")
    assert rep_rec_only["overall_passed"] is False
    assert "LightGBM" in rep_rec_only["gates"][0]["details"]["unverified_aliases"]
    assert any(
        e.startswith("serving_artifact_unverified:")
        for e in rep_rec_only["gates"][0]["details"]["invariant_failures"].get("LightGBM", ())
    )

    # --- F4 #3: Raising ImportError inside `_artifact_block_reason` -> status="unverified" & G-C2 FAIL! ---
    def _raise_import_err(*_a: Any, **_kw: Any) -> str | None:
        raise ImportError("cannot import name 'simulated_missing_blocker'")

    with monkeypatch.context() as mp:
        mp.setattr(serving_resolver, "_artifact_block_reason", _raise_import_err)
        sac_imp = modal_container_worker._run_serving_artifact_block_reason(
            alias="LightGBM",
            metadata=lgbm_meta,
            artifact_filename=lgbm_meta["artifact_path"],
            artifact_sha256=lgbm_meta["checksum"],
        )
        assert sac_imp["status"] == "unverified"
        assert "blocker_dependency_not_merged:" in str(sac_imp["reason"])

        gc2_imp = build_gc2_d7_fixture(tmp_path / "f4_import_err", aliases=V3_REQUIRED_ALIASES, card_id="704")
        rep_imp = check_gc2_d7.check_gc2_d7(gc2_imp, gate="G-C2")
        assert rep_imp["overall_passed"] is False
        assert "LightGBM" in rep_imp["gates"][0]["details"]["unverified_aliases"]
        assert "release_serving_artifact_unverified:LightGBM:blocker_dependency_not_merged:" in rep_imp["gates"][0]["reason"]

    # --- S5: Wrong extension (`.pkl`) rejected when `ALLOWED_ARTIFACT_EXTENSIONS` is present ---
    with monkeypatch.context() as mp:
        if not hasattr(serving_resolver, "ALLOWED_ARTIFACT_EXTENSIONS"):
            # On pre-C13 base (`5293834af`), also exercise the ALLOWED_ARTIFACT_EXTENSIONS branch directly.
            mp.setattr(
                serving_resolver,
                "ALLOWED_ARTIFACT_EXTENSIONS",
                {"LightGBM": frozenset({"joblib", "txt"})},
                raising=False,
            )
        sac_bad_ext = modal_container_worker._run_serving_artifact_block_reason(
            alias="LightGBM",
            metadata=lgbm_meta,
            artifact_filename="LightGBM.pkl",
            artifact_sha256=lgbm_meta["checksum"],
        )
        assert sac_bad_ext["status"] == "blocked", f"Wrong extension .pkl must be blocked, got {sac_bad_ext}"
        assert "artifact_extension_pkl_expected_" in str(sac_bad_ext["blocker"])
        errs_ext = check_gc2_d7._check_v3_type_invariants(
            resolve_model_type_spec("LightGBM"),
            _wrap_receipt("LightGBM", {"serving_artifact_check": sac_bad_ext}),
            expected_image_id=expected_image_id,
        )
        assert any(e.startswith("serving_artifact_blocked:artifact_extension_pkl_expected_") for e in errs_ext)
