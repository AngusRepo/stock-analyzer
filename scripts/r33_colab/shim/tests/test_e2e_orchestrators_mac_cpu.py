"""Mac CPU end-to-end fixture tests running unmodified `modal_app` orchestrators through the shim.

Covers C2 Mac CPU acceptance criteria (0 CU, zero real GCS/network calls):
1. `walk_forward_orchestrator`: 1 window (`w0`), 2 families (`ExtraTrees` formal + `et_mkt0` challenger
   `ExtraTrees_MKT0`) through real `modal_app.walk_forward_orchestrator`, real `train_wf_tree_window`,
   real `train_wf_tree_market_challenger`, real `GpuGate`/`run_challenger`, and real `publish_oof_manifest`.
   Asserts outbox layout matches GCS layout, manifest is written and valid, and zero real network/GCS calls occur.
2. `retrain_orchestrator`: 1 tree model (`ExtraTrees`) through real `modal_app.retrain_orchestrator` and
   real `train_tree_models`. Asserts model artifact + metadata + `ic_tracking.json` are written to outbox,
   `durable_followup_payload` is returned, and `followup_webhook_url` HTTP POST is blocked by `net_guard`
   (never sent).
"""
from __future__ import annotations

import hashlib
import importlib
import io
import json
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from scripts.r33_colab.shim.runtime import (
    ShimRuntime,
    ShimRuntimeConfig,
    compute_shim_tree_sha256,
)

REPO_ROOT = Path(__file__).resolve().parents[4]
TEST_PRODUCER_SHA = "c" * 40
TARGET_SEMANTIC = "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
FEATURE131_SEMANTIC = "formal131-without-unverified-daily-owners-v1"
R33_PROFILE = "active8-release-model-profiles-v7-r33-exo131"


def _business_days(start: date, count: int) -> list[str]:
    days: list[str] = []
    cur = start
    while len(days) < count:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


def _npz_bytes(**arrays: Any) -> bytes:
    buf = io.BytesIO()
    np.savez(buf, **arrays)
    return buf.getvalue()


def _build_canonical_prep_fixture(
    staged_dir: Path,
    *,
    producer_sha: str,
    prep_prefix: str = "universal",
    sequence_prefix: str = "universal/sequence_long/latest",
) -> dict[str, Any]:
    """Create a realistic small canonical-adjusted prep + sequence fixture matching `modal_app.py` contracts."""
    ml_service_dir = str((REPO_ROOT / "ml-service").resolve())
    if ml_service_dir not in sys.path:
        sys.path.insert(0, ml_service_dir)
    from app.features import FEATURE_IMPUTATION_SEMANTIC_VERSION
    from app.formal_feature_contract import FEATURES131

    days_ext = _business_days(date(2025, 1, 2), 100)
    days = days_ext[:90]
    symbols_pool = [f"{2300 + i}" for i in range(12)]
    rng = np.random.default_rng(42)

    n_days = len(days)
    n_syms = len(symbols_pool)
    n_rows = n_days * n_syms
    n_features = len(FEATURES131)

    X = rng.normal(0.0, 1.0, size=(n_rows, n_features)).astype(np.float32)
    # Create mild cross-sectional signal on feature 0 so ExtraTrees learns deterministic non-degenerate ranks.
    signal = 0.03 * X[:, 0] + rng.normal(0.0, 0.01, size=n_rows)
    target_returns = signal.astype(np.float64)

    dates_list: list[str] = []
    symbols_list: list[str] = []
    markets_list: list[str] = []
    label_known_list: list[str] = []
    y = np.zeros(n_rows, dtype=np.float64)

    for d_idx, day in enumerate(days):
        known_day = days_ext[d_idx + 5]
        start_i = d_idx * n_syms
        end_i = start_i + n_syms
        day_rets = target_returns[start_i:end_i]
        order = np.argsort(np.argsort(day_rets))
        y[start_i:end_i] = (order + 0.5) / float(n_syms)
        for sym in symbols_pool:
            dates_list.append(day)
            symbols_list.append(sym)
            markets_list.append("LISTED")
            label_known_list.append(known_day)

    batch_bytes = _npz_bytes(
        X=X,
        y=y,
        target_returns=target_returns,
        dates=np.asarray(dates_list, dtype=object),
        symbols=np.asarray(symbols_list, dtype=object),
        markets=np.asarray(markets_list, dtype=object),
        label_known_dates=np.asarray(label_known_list, dtype=object),
        missingness_rates=np.zeros(n_features, dtype=np.float64),
    )
    batch_rel = f"{prep_prefix}/prep/batch_0.npz"
    feature_names_rel = f"{prep_prefix}/prep/feature_names.json"
    manifest_rel = f"{prep_prefix}/prep/manifest.json"

    manifest: dict[str, Any] = {
        "schema_version": "active8-canonical-adjusted-prep-v3",
        "status": "ready",
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "feature_imputation_semantic": FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "producer_source_sha": producer_sha,
        "output_gcs_prefix": prep_prefix,
        "target_semantic_version": TARGET_SEMANTIC,
        "roundtrip_cost_bps": 18.0,
        "source_business_date": days[-1],
        "batch_rows": [n_rows],
        "output_rows": n_rows,
        "output_checksums": {
            batch_rel: hashlib.sha256(batch_bytes).hexdigest(),
        },
    }
    manifest["manifest_checksum"] = hashlib.sha256(
        json.dumps(manifest, sort_keys=True).encode("utf-8")
    ).hexdigest()

    # Minimal valid sequence_records_v3 fixture (>=10 valid records required by preflight).
    records = np.empty(12, dtype=object)
    for idx, sym in enumerate(symbols_pool):
        records[idx] = {
            "symbol": sym,
            "dates": days[:15],
            "open": [100.0 + i for i in range(15)],
            "close": [101.0 + i for i in range(15)],
            "target_semantic_version": TARGET_SEMANTIC,
        }
    seq_batch_bytes = _npz_bytes(sequence_records=records)
    seq_manifest = {
        "schema_version": "sequence-prep-v3",
        "contract": "sequence_records_v3",
        "target_semantic_version": TARGET_SEMANTIC,
        "output_gcs_prefix": sequence_prefix,
    }
    seq_manifest_rel = f"{sequence_prefix}/prep/sequence_manifest.json"
    seq_batch_rel = f"{sequence_prefix}/prep/batch_0.npz"

    staged_files: dict[str, bytes] = {
        batch_rel: batch_bytes,
        feature_names_rel: json.dumps(list(FEATURES131)).encode("utf-8"),
        manifest_rel: json.dumps(manifest, sort_keys=True).encode("utf-8"),
        seq_manifest_rel: json.dumps(seq_manifest, sort_keys=True).encode("utf-8"),
        seq_batch_rel: seq_batch_bytes,
    }
    for rel, raw in staged_files.items():
        fp = staged_dir / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(raw)

    return {
        "days": days,
        "days_ext": days_ext,
        "stage_list": tuple(sorted(staged_files.keys())),
        "prep_manifest": manifest,
        "prep_manifest_path": manifest_rel,
        "prep_prefix": prep_prefix,
        "sequence_prefix": sequence_prefix,
    }


@pytest.mark.parametrize("execution_mode", ["auto", "thread"])
def test_e2e_mac_cpu_walk_forward_orchestrator_1_window_2_families_incl_challenger(
    tmp_path: Path,
    execution_mode: str,
) -> None:
    """Run real `modal_app.walk_forward_orchestrator` on Mac CPU: 1 window, ExtraTrees + et_mkt0 challenger."""
    staged_dir = tmp_path / "staged"
    outbox_dir = tmp_path / "outbox"
    receipt_path = tmp_path / "work" / "oof_execution_receipt.json"
    cohort_id = f"r33-mac-smoke-w0-{execution_mode}"

    fixture = _build_canonical_prep_fixture(staged_dir, producer_sha=TEST_PRODUCER_SHA)
    days = fixture["days"]

    cfg = ShimRuntimeConfig(
        producer_sha=TEST_PRODUCER_SHA,
        staged_dir=staged_dir,
        outbox_dir=outbox_dir,
        repo_root=REPO_ROOT,
        stage_list=fixture["stage_list"],
        writable_prefixes=(
            f"walk_forward/oof_cohorts/{cohort_id}/",
            f"universal/oof/{cohort_id}/",
            "universal/oos/",
            "universal/manifests/",
            "universal/frozen_models/",
            "walk_forward/w0/",
            "universal/extratrees/",
            "universal/extratrees_mkt0/",
        ),
        gpu_tokens=2,
        ram_budget_mb=16384,
        execution_mode=execution_mode,  # type: ignore[arg-type]
    )

    saved_modal_app = sys.modules.pop("modal_app", None)
    try:
        with ShimRuntime(cfg) as rt:
            modal_app = importlib.import_module("modal_app")

            payload = {
                "cohort_id": cohort_id,
                "start_date": days[0],
                "end_date": days[-1],
                "train_window_days": 50,
                "test_window_days": 20,
                "batch_count": 1,
                "prep_gcs_prefix": fixture["prep_prefix"],
                "sequence_gcs_prefix": fixture["sequence_prefix"],
                "sequence_batch_count": 1,
                "model_profile_schema_version": R33_PROFILE,
                "models": ["ExtraTrees"],
                "challenger_models": ["et_mkt0"],
                "concurrent_windows": 1,
                "windows": [
                    {
                        "window_id": 0,
                        "train_start": days[0],
                        "train_end": days[55],
                        "test_start": days[62],
                        "test_end": days[84],
                    }
                ],
                "hmm_windows": {},
            }

            wf_result = modal_app.walk_forward_orchestrator.local(payload)
            receipt = rt.write_execution_receipt(
                receipt_path,
                run_mode="oof",
                cohort_id=cohort_id,
                run_key="mac-smoke-oof",
            )

        assert wf_result.get("status") != "failed_preflight", f"Preflight failed: {wf_result}"
        assert wf_result["gcs_path"] == f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
        assert wf_result["publication_mode"] == "new_cohort"
        assert len(wf_result["manifest_checksum"]) == 64

        # Verify GCS outbox layout matches production layout exactly
        manifest_file = outbox_dir / f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
        formal_oof = outbox_dir / f"universal/oof/{cohort_id}/w0/extratrees.npz"
        challenger_oof = outbox_dir / f"universal/oof/{cohort_id}/w0/extratrees_mkt0.npz"

        assert manifest_file.is_file(), f"Missing manifest in outbox: {list(outbox_dir.rglob('*'))}"
        assert formal_oof.is_file(), f"Missing ExtraTrees OOF npz in outbox: {list(outbox_dir.rglob('*'))}"
        assert challenger_oof.is_file(), f"Missing ExtraTrees_MKT0 challenger OOF npz in outbox: {list(outbox_dir.rglob('*'))}"

        manifest_doc = json.loads(manifest_file.read_text(encoding="utf-8"))
        assert manifest_doc["schema_version"] == "active8-oof-cohort-manifest-v5"
        assert manifest_doc["cohort_id"] == cohort_id
        assert len(manifest_doc["windows"]) == 1
        w0 = manifest_doc["windows"][0]
        assert w0["model_metrics"]["ExtraTrees"]["status"] == "ready"
        assert w0["model_metrics"]["ExtraTrees"]["oof_artifact"] == f"universal/oof/{cohort_id}/w0/extratrees.npz"
        assert w0["challenger_metrics"]["et_mkt0"]["status"] == "ready"
        assert w0["challenger_metrics"]["et_mkt0"]["oof_artifact"] == f"universal/oof/{cohort_id}/w0/extratrees_mkt0.npz"

        # Receipt records deterministic shim_tree_sha256 and all outbox files
        assert receipt["shim_tree_sha256"] == compute_shim_tree_sha256()
        assert f"walk_forward/oof_cohorts/{cohort_id}/manifest.json" in receipt["files"]
        assert f"universal/oof/{cohort_id}/w0/extratrees.npz" in receipt["files"]
        assert f"universal/oof/{cohort_id}/w0/extratrees_mkt0.npz" in receipt["files"]
    finally:
        sys.modules.pop("modal_app", None)
        if saved_modal_app is not None:
            sys.modules["modal_app"] = saved_modal_app


@pytest.mark.parametrize("execution_mode", ["auto", "thread"])
def test_e2e_mac_cpu_retrain_orchestrator_1_tree_model_and_webhook_blocked(
    tmp_path: Path,
    execution_mode: str,
) -> None:
    """Run real `modal_app.retrain_orchestrator` on Mac CPU (both default `auto`/process and `thread`)."""
    staged_dir = tmp_path / "staged"
    outbox_dir = tmp_path / "outbox"
    receipt_path = tmp_path / "work" / "full_fit_execution_receipt.json"

    fixture = _build_canonical_prep_fixture(staged_dir, producer_sha=TEST_PRODUCER_SHA)
    days = fixture["days"]

    candidate_version = f"v20261216macsmoke{execution_mode}"
    cfg = ShimRuntimeConfig(
        producer_sha=TEST_PRODUCER_SHA,
        staged_dir=staged_dir,
        outbox_dir=outbox_dir,
        repo_root=REPO_ROOT,
        stage_list=fixture["stage_list"],
        writable_prefixes=(
            "training_call_journal/",
            "universal/extratrees/",
            "universal/ic_tracking.json",
            "universal/ic_history/",
            "universal/oof/",
            "universal/oos/",
            "universal/manifests/",
            "universal/frozen_models/",
            "universal/models/",
            "universal/model_pool.json",
            "walk_forward/oof_cohorts/",
        ),
        gpu_tokens=2,
        ram_budget_mb=16384,
        execution_mode=execution_mode,  # type: ignore[arg-type]
    )

    saved_modal_app = sys.modules.pop("modal_app", None)
    try:
        with ShimRuntime(cfg) as rt:
            modal_app = importlib.import_module("modal_app")

            from services.active8_release_training_contract import build_release_training_contract

            # run_date must be >= max(label_known_dates) so PIT deployment refit guard sees zero future labels.
            run_date = fixture["days_ext"][95]
            dataset_snapshot = {
                "kind": "backtest_dataset",
                "schema_version": "backtest-dataset-parquet-v2",
                "snapshot_id": "backtest_dataset:mac-smoke-001",
                "checksum": "sha256:" + fixture["prep_manifest"]["manifest_checksum"],
                "row_count": fixture["prep_manifest"]["output_rows"],
                "gcs_uri": "gs://r33-colab-local-mirror/universal/prep/manifest.json",
                "producer_run_id": "mac-smoke-prep-001",
                "components": ["prices", "indicators", "chips", "canonical_fundamentals"],
                "business_date": run_date,
                "manifest_path": fixture["prep_manifest_path"],
                "manifest_checksum": fixture["prep_manifest"]["manifest_checksum"],
                "feature_semantic_version": FEATURE131_SEMANTIC,
                "gcs_prefix": fixture["prep_prefix"],
                "batch_count": 1,
            }
            release_contract = build_release_training_contract(
                run_date=run_date,
                dataset_snapshot=dataset_snapshot,
                producer_source_sha=TEST_PRODUCER_SHA,
                model_profile_schema_version=R33_PROFILE,
                models=["ExtraTrees"],
            )

            payload = {
                "run_id": "mac-smoke-fullfit-001",
                "lock_key": "lock-mac-smoke",
                "run_date": run_date,
                "batch_count": 1,
                "gcs_prefix": fixture["prep_prefix"],
                "candidate_type": "oof_full_fit_release",
                "candidate_version": candidate_version,
                "dataset_snapshot": dataset_snapshot,
                "release_training_contract": release_contract,
                "model_profile_schema_version": R33_PROFILE,
                "feature_semantic_version": FEATURE131_SEMANTIC,
                "feature_release_mode": "approved_full131_v1",
                "label_horizon_days": 5,
                "disable_stale_prep_guard": True,
                "shap_audit_mode": "skip",
                # Deliberately supply a followup_webhook_url to prove net_guard blocks outbound HTTP!
                "followup_webhook_url": "https://controller.invalid/api/retrain/followup",
            }

            rt_result = modal_app.retrain_orchestrator.local(payload)
            receipt = rt.write_execution_receipt(
                receipt_path,
                run_mode="full_fit",
                run_id="mac-smoke-fullfit-001",
                run_key="mac-smoke-fullfit",
            )

        # 1. Orchestrator succeeded & returned durable_followup_payload
        assert rt_result["stages"]["train"]["status"] == "ok", f"Train stage failed: {rt_result}"
        assert "durable_followup_payload" in rt_result
        durable = rt_result["durable_followup_payload"]
        assert durable["run_id"] == "mac-smoke-fullfit-001"
        assert durable["candidate_version"] == candidate_version
        assert durable["status"] in ("completed", "ok", "success") or "train" in (durable.get("stages") or {})

        # 2. Followup webhook was BLOCKED by net_guard (never sent!)
        assert "followup" in rt_result
        assert "error" in rt_result["followup"]
        assert "outbound_network_blocked" in rt_result["followup"]["error"]

        # 3. Tree model artifact + metadata + ic_tracking.json written into outbox
        outbox_paths = sorted(receipt["files"].keys())
        assert "universal/ic_tracking.json" in outbox_paths
        et_artifacts = [p for p in outbox_paths if "extratrees" in p.lower()]
        assert et_artifacts, f"Expected ExtraTrees artifact files in outbox, got: {outbox_paths}"
        assert any(p.endswith(".json") for p in et_artifacts), f"Expected metadata JSON in {et_artifacts}"

        # 4. Receipt has deterministic shim_tree_sha256
        assert receipt["shim_tree_sha256"] == compute_shim_tree_sha256()
        assert receipt["producer_source_sha"] == TEST_PRODUCER_SHA
    finally:
        sys.modules.pop("modal_app", None)
        if saved_modal_app is not None:
            sys.modules["modal_app"] = saved_modal_app


def test_run_shim_job_oof_discovery_and_full_fit_terminal_json(tmp_path: Path) -> None:
    """Verify `run_shim_job` (C3 runner entrypoint) for OOF read-set discovery and full-fit terminal.json."""
    from scripts.r33_colab.shim.run_job import run_shim_job

    staged_dir = tmp_path / "staged"
    outbox_oof = tmp_path / "outbox_oof"
    outbox_ff = tmp_path / "outbox_ff"
    stage_list_out = tmp_path / "work" / "stage_list.json"
    oof_receipt_out = tmp_path / "work" / "oof_receipt.json"
    ff_receipt_out = tmp_path / "work" / "ff_receipt.json"
    cohort_id = "r33-mac-runjob-w0"

    fixture = _build_canonical_prep_fixture(staged_dir, producer_sha=TEST_PRODUCER_SHA)
    days = fixture["days"]

    # 1. OOF run with discover_reads=True generates deterministic stage_list.json
    oof_req = {
        "cohort_id": cohort_id,
        "start_date": days[0],
        "end_date": days[-1],
        "train_window_days": 50,
        "test_window_days": 20,
        "batch_count": 1,
        "prep_gcs_prefix": fixture["prep_prefix"],
        "sequence_gcs_prefix": fixture["sequence_prefix"],
        "sequence_batch_count": 1,
        "model_profile_schema_version": R33_PROFILE,
        "models": ["ExtraTrees"],
        "challenger_models": [],
        "challenger_models_disabled": True,
        "concurrent_windows": 1,
        "windows": [
            {
                "window_id": 0,
                "train_start": days[0],
                "train_end": days[55],
                "test_start": days[62],
                "test_end": days[84],
            }
        ],
        "hmm_windows": {},
    }
    oof_summary = run_shim_job(
        run_mode="oof",
        producer_sha=TEST_PRODUCER_SHA,
        staged_dir=staged_dir,
        outbox_dir=outbox_oof,
        request_payload=oof_req,
        repo_root=REPO_ROOT,
        cohort_id=cohort_id,
        run_key="rk-oof-discovery",
        discover_reads=True,
        stage_list_output=stage_list_out,
        receipt_output=oof_receipt_out,
        execution_mode="auto",
    )
    assert stage_list_out.is_file()
    discovered = json.loads(stage_list_out.read_text(encoding="utf-8"))
    assert "universal/prep/manifest.json" in discovered["paths"]
    assert "universal/prep/batch_0.npz" in discovered["paths"]
    assert "universal/prep/feature_names.json" in discovered["paths"]
    assert oof_summary["execution_receipt"]["shim_tree_sha256"] == compute_shim_tree_sha256()

    # 2. Full-fit run writes <cutoff>.<run_id>.terminal.json serialized with sort_keys=True (walk_forward.py:1705)
    run_date = fixture["days_ext"][95]
    ml_ctl_dir = str((REPO_ROOT / "ml-controller").resolve())
    if ml_ctl_dir not in sys.path:
        sys.path.insert(0, ml_ctl_dir)
    from services.active8_release_training_contract import build_release_training_contract

    dataset_snapshot = {
        "kind": "backtest_dataset",
        "schema_version": "backtest-dataset-parquet-v2",
        "snapshot_id": "backtest_dataset:mac-runjob-001",
        "checksum": "sha256:" + fixture["prep_manifest"]["manifest_checksum"],
        "row_count": fixture["prep_manifest"]["output_rows"],
        "gcs_uri": "gs://r33-colab-local-mirror/universal/prep/manifest.json",
        "producer_run_id": "mac-runjob-prep-001",
        "components": ["prices", "indicators", "chips", "canonical_fundamentals"],
        "business_date": run_date,
        "manifest_path": fixture["prep_manifest_path"],
        "manifest_checksum": fixture["prep_manifest"]["manifest_checksum"],
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "gcs_prefix": fixture["prep_prefix"],
        "batch_count": 1,
    }
    release_contract = build_release_training_contract(
        run_date=run_date,
        dataset_snapshot=dataset_snapshot,
        producer_source_sha=TEST_PRODUCER_SHA,
        model_profile_schema_version=R33_PROFILE,
        models=["ExtraTrees"],
    )
    ff_req = {
        "run_id": "mac-runjob-ff-001",
        "lock_key": "lock-runjob",
        "run_date": run_date,
        "knowledge_cutoff_date": run_date,
        "batch_count": 1,
        "gcs_prefix": fixture["prep_prefix"],
        "candidate_type": "oof_full_fit_release",
        "candidate_version": "v20261216runjob",
        "dataset_snapshot": dataset_snapshot,
        "release_training_contract": release_contract,
        "model_profile_schema_version": R33_PROFILE,
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "feature_release_mode": "approved_full131_v1",
        "label_horizon_days": 5,
        "disable_stale_prep_guard": True,
        "shap_audit_mode": "skip",
        # run_shim_job MUST strip followup_webhook_url before calling retrain_orchestrator
        "followup_webhook_url": "https://controller.invalid/should-be-stripped",
    }
    ff_summary = run_shim_job(
        run_mode="full_fit",
        producer_sha=TEST_PRODUCER_SHA,
        staged_dir=staged_dir,
        outbox_dir=outbox_ff,
        request_payload=ff_req,
        repo_root=REPO_ROOT,
        cohort_id=cohort_id,
        run_key="rk-ff-runjob",
        stage_list=tuple(discovered["paths"]),
        receipt_output=ff_receipt_out,
        execution_mode="auto",
    )
    assert "followup" not in ff_summary["orchestrator_result"]
    term_rel = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{run_date}.mac-runjob-ff-001.terminal.json"
    term_file = outbox_ff / term_rel
    assert term_file.is_file()
    raw_term = term_file.read_text(encoding="utf-8")
    durable = ff_summary["orchestrator_result"]["durable_followup_payload"]
    assert raw_term == json.dumps(durable, sort_keys=True)
    assert term_rel in ff_summary["execution_receipt"]["files"]
    assert ff_summary["execution_receipt"]["shim_tree_sha256"] == compute_shim_tree_sha256()
