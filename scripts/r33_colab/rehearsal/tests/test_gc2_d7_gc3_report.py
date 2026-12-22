"""Pass, fail, and mutation fixture tests for Modal ephemeral loader (F1), G-C2/D7 (F2 & S1), G-C3 (S3), and report.py (F3)."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from scripts.r33_colab.poller.auth_store import derive_run_key
from scripts.r33_colab.rehearsal import (
    check_gb1,
    check_gb2,
    check_gb6,
    check_gc2_d7,
    check_gc3,
    gb6_upload_wrapper,
    modal_ephemeral_loader,
    report,
)
from scripts.r33_colab.rehearsal.common import (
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
    build_gc2_d7_fixture,
    build_rehearsal_oof_dir,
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

    # Second real ExtraTrees_MKT16O artifact with 145 features & official_flow block.
    x_16o = rng.normal(0.0, 1.0, size=(n_rows, n_feat_16o)).astype(np.float32)
    y_16o = (x_16o[:, 0] * 0.5 + x_16o[:, -1] * 0.25).astype(np.float64)
    et16_model = ExtraTreesRegressor(n_estimators=3, max_depth=3, random_state=7, n_jobs=1)
    et16_model.fit(x_16o, y_16o)
    expected_16o_preds = et16_model.predict(x_16o).astype(np.float64)

    et16_bytes = save_extratrees_npz(et16_model)
    et16_path = root / "artifacts" / "ExtraTrees_MKT16O.npz"
    et16_path.write_bytes(et16_bytes)
    feat_names_16o = [f"f{i}" for i in range(n_feat_16o - 1)] + ["oflow_net_buy"]
    et16_meta = {
        "model_name": "ExtraTrees_MKT16O",
        "version": "v-test",
        "checksum": "sha256:" + hashlib.sha256(et16_bytes).hexdigest(),
        "feature_names": feat_names_16o,
        "market_blocks": ["mkt16", "official_flow"],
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

    # Verify V3 invariants were read DIRECTLY from loaded model objects!
    et_rec = receipt["receipts"]["ExtraTrees"]
    et16_rec = receipt["receipts"]["ExtraTrees_MKT16O"]
    assert et_rec["invariants"]["feature_count"] == 5
    assert et16_rec["invariants"]["feature_count"] == 145
    assert et16_rec["invariants"]["official_flow_block_present"] is True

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
    assert rc == 0
    rep = json.loads(out_gc2.read_text(encoding="utf-8"))
    gate = rep["gates"][0]
    assert gate["gate"] == "G-C2"
    assert gate["passed"] is True
    assert gate["metrics"]["expected_model_type_count"] == 19
    assert gate["metrics"]["grade_E_count"] == 19
    assert gate["metrics"]["grade_D_count"] == 0
    assert gate["metrics"]["validate_release_artifact_receipts_ok"] is True
    assert gate["metrics"]["artifacts_missing_pit_binding_empty"] is True
    assert gate["metrics"]["total_cost_usd"] <= 1.00
    assert gate["metrics"]["summed_per_model_cost_usd"] == pytest.approx(gate["metrics"]["total_cost_usd"])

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
    assert rc_d7 == 0
    rep_d7 = json.loads(out_d7.read_text(encoding="utf-8"))
    assert rep_d7["gates"][0]["gate"] == "D7"
    assert rep_d7["gates"][0]["passed"] is True
    assert rep_d7["gates"][0]["metrics"]["budget_cap_usd"] == 2.00
    assert rep_d7["gates"][0]["metrics"]["compared_count"] == len(D7_REQUIRED_NEW_ALIASES)

    # D7 with 12/29 PR-2b + #805 scope (7 aliases).
    d7_dec29_dir = build_gc2_d7_fixture(tmp_path / "d7_dec29", aliases=D7_DEC29_NEW_ALIASES, card_id="726", per_model_cost=0.15)
    rc_d7_29 = check_gc2_d7.main([
        "--input-dir", str(d7_dec29_dir),
        "--gate", "D7",
        "--d7-scope", "dec29-new",
        "--candidates", ",".join(D7_DEC29_NEW_ALIASES),
    ])
    assert rc_d7_29 == 0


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

    manifest = {
        "cohort_id": cohort_id,
        "manifest_checksum": manifest_checksum,
        "end_date": "2026-11-27",
        "model_profile_schema_version": R33_PROFILE,
        "producer_source_sha": live_head_sha(),
    }
    pit_cert = {"receipt": {"contract_version": pit_contract}, "receipt_sha256": pit_sha}
    selection_stamp = {"cohort_id": cohort_id, "manifest_checksum": manifest_checksum, "receipt_checksum": "9" * 64}

    train_regs: dict[str, Any] = {}
    for model_name in roster:
        meta_rel = f"universal/artifacts/{run_id}/{model_name}.meta.json"
        art_rel = f"universal/artifacts/{run_id}/{model_name}.bin"
        meta_doc = {
            "model_name": model_name,
            "version": version,
            "target_semantic_version": target_sem,
            "point_in_time_vintage_certified": True,
            "pit_certification_sha256": pit_sha,
            "pit_contract_version": pit_contract,
        }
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
    expected_registry = register_candidates(
        list(preview_d1.artifact_rows.values()),
        release_models=roster,
        expected_run_id=run_id,
        upsert=lambda *a, **k: {"success": True},
        selection_stamp=selection_stamp,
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
    rep = build_gate_report(
        script=f"check_{gate.lower().replace('-', '')}",
        input_dir=folder,
        gates=[
            GateRow(
                gate=gate,
                passed=passed,
                reason=reason,
                metrics=metrics or {},
                evidence_level=EVIDENCE_VERIFIED,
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

    # 3. Real G-B6 upload Run 1 (wrapper, interrupt=3) + Run 2 (real verify_publish CLI) -> check_gb6 CLI (NO --run-key!)
    _, FakeBucket = load_c4_fakes(REPO_ROOT)
    bucket = FakeBucket()
    gb6_logs = tmp_path / "e2e_gb6_logs"
    rc1 = gb6_upload_wrapper.main(
        [
            "--mode", "oof",
            "--outbox", str(fx["outbox_dir"]),
            "--vm-sha-manifest", str(fx["root"] / "vm_sha256_manifest.json"),
            "--request-json", str(fx["root"] / "oof_request.json"),
            "--expected-request-sha256", fx["run_meta"]["expected_request_sha256"],
            "--code-tar-commit-sha", head,
            "--run-meta-json", str(fx["root"] / "run_meta.json"),
            "--staged-inputs", str(fx["staged_dir"]),
            "--shadow-prefix", "shadow/r33-e2e",
            "--interrupt-after", "3",
            "--output-log", str(gb6_logs / "upload_run1.json"),
        ],
        injected_bucket=bucket,
    )
    capsys.readouterr()
    assert rc1 == 2
    rc2 = verify_publish_cli.run_cli(
        [
            "verify-oof",
            "--outbox", str(fx["outbox_dir"]),
            "--vm-sha-manifest", str(fx["root"] / "vm_sha256_manifest.json"),
            "--request-json", str(fx["root"] / "oof_request.json"),
            "--expected-request-sha256", fx["run_meta"]["expected_request_sha256"],
            "--code-tar-commit-sha", head,
            "--run-meta-json", str(fx["root"] / "run_meta.json"),
            "--expected-rows-per-family", str(fx["expected_rows_per_family"]),
            "--staged-inputs", str(fx["staged_dir"]),
            "--shadow-prefix", "shadow/r33-e2e",
            "--upload",
        ],
        injected_bucket=bucket,
    )
    captured = capsys.readouterr()
    assert rc2 == 0, f"verify_publish_cli failed: {captured.err}"
    (gb6_logs / "upload_run2.json").write_text(captured.out, encoding="utf-8")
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
    assert check_gc2_d7.main([
        "--input-dir", str(gc2_dir),
        "--gate", "G-C2",
        "--output", str(gates_dir / "07_G-C2.json"),
    ]) == 0

    d7_dir = build_gc2_d7_fixture(
        tmp_path / "e2e_d7",
        aliases=D7_REQUIRED_NEW_ALIASES,
        card_id="726",
        live_sha=head,
        cohort_id=live_cohort,
        run_key=real_d7_rk,
    )
    assert check_gc2_d7.main([
        "--input-dir", str(d7_dir),
        "--gate", "D7",
        "--output", str(gates_dir / "10_D7.json"),
    ]) == 0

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
