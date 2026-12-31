"""Card #1066 Batch 1 acceptance tests for Items 2, 4, 5, 6, and 7.

Safety & compliance:
- 0 real `colab` CLI calls, 0 real VM boots, 0 real GCS writes.
- Real December mirror checks inspect ONLY row counts, date counts, and symbol counts
  (NEVER IC, returns, Sharpe, accuracy, stock tickers, accounts, or tokens).
"""
from __future__ import annotations

import asyncio
import copy
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import sys
from typing import Any

import numpy as np
import pytest

REPO_ROOT = Path(__file__).resolve().parents[4]
for _p in (str(REPO_ROOT), str(REPO_ROOT / "ml-controller"), str(REPO_ROOT / "ml-service")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from scripts.r33_colab.monthly_direct.cli import main as cli_main
from scripts.r33_colab.monthly_direct.config import MonthlyDirectConfig
from scripts.r33_colab.monthly_direct.preflight import (
    evaluate_a1_cross_env_guard,
    is_canonical_request_path,
    load_and_verify_request,
    resolve_canonical_model_names,
    run_preflight,
)
from scripts.r33_colab.monthly_direct.publish import run_publish
from scripts.r33_colab.monthly_direct.shadow_readback import run_shadow_readback
from scripts.r33_colab.monthly_direct.state import (
    atomic_write_bytes_0600,
    atomic_write_json_0600,
    run_dir_for,
    saved_inputs_dir,
    saved_inputs_manifest_path,
    sha256_bytes_hex,
    write_or_verify_target_lock,
)
from scripts.r33_colab.monthly_direct.tests.test_monthly_direct import (
    FIXED_NOW,
    FakeDiscord,
    FakeGcsBucket,
    FakeGcsStore,
    PRODUCER_SHA,
    RUNTIME_A100,
    _make_base_env,
    _make_secure_file,
    _ok_adc,
    _ok_colab,
    _ok_pkgs,
    _seed_full_fit_gcs_request,
    _seed_oof_gcs_request,
)
from scripts.r33_colab.poller.auth_store import derive_run_key
from scripts.r33_colab.poller.c3_adapter import plan_stage_objects_for_request
from scripts.r33_colab.poller.poller import ExternalRequest, compute_request_sha256
from scripts.r33_colab.verify_publish.common import ExecutionMetadata, VerificationError, sha256_bytes
from scripts.r33_colab.verify_publish.full_fit_verifier import verify_full_fit_outbox
from scripts.r33_colab.verify_publish.oof_verifier import verify_oof_outbox
from scripts.r33_colab.verify_publish.tests.conftest import (
    build_full_fit_outbox_fixture,
    build_oof_outbox_fixture,
    make_npz_bytes,
    make_valid_extratrees_npz_bytes,
    make_valid_lgbm_txt_bytes,
    make_valid_nf_zip_transitional_bytes,
    make_valid_pt_bytes,
    resign_oof_manifest,
)

MIRROR_STAGED = Path("/Volumes/FireCuda/CloudCode/data/r33-colab-mirror/shadow-a-20261218/staged")
D7_726_STAGE = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/m1c/d7-726/stage-3ce542e5")
DEC_COHORT_ID = (
    "active8-oof-v9-feature-semantic-source-attested-v7-r33-exo131-"
    "r0fb3ec7a-2026-01-19-2026-11-27-tr60-te21"
)


class _StrictPlannedOnlyBucket:
    """Fake GCS bucket that raises AssertionError on ANY read outside planned rel_paths (lazy disk read)."""

    def __init__(self, *, name: str, planned_paths: dict[str, Path]) -> None:
        self.name = name
        self._planned = dict(planned_paths)
        self.read_paths: list[str] = []

    def blob(self, blob_name: str, *_args: Any, **_kwargs: Any) -> Any:
        bucket = self

        class _StrictBlob:
            name = blob_name

            def exists(self) -> bool:
                if blob_name not in bucket._planned:
                    raise AssertionError(f"UNPLANNED_GCS_EXISTS_CHECK:{blob_name}")
                return True

            def download_as_bytes(self) -> bytes:
                if blob_name not in bucket._planned:
                    raise AssertionError(f"UNPLANNED_GCS_READ:{blob_name}")
                bucket.read_paths.append(blob_name)
                return bucket._planned[blob_name].read_bytes()

            def download_as_text(self, encoding: str = "utf-8") -> str:
                return self.download_as_bytes().decode(encoding)

        return _StrictBlob()


class _LocalMirrorStore:
    """Read-only store backed by a dict of relative path -> local Path (supports deleting paths for negative tests)."""

    def __init__(self, files: dict[str, Path]) -> None:
        self.files = dict(files)

    def exists(self, path: str) -> bool:
        return path in self.files

    def list_paths(self, prefix: str) -> list[str]:
        return sorted(k for k in self.files if k.startswith(prefix))

    def read_bytes(self, path: str) -> bytes | None:
        p = self.files.get(path)
        return p.read_bytes() if p is not None else None

    def read_json(self, path: str) -> Any:
        raw = self.read_bytes(path)
        return None if raw is None else json.loads(raw.decode("utf-8-sig"))


def _generate_controller_oof_request(
    monkeypatch: pytest.MonkeyPatch,
    *,
    bucket: Any,
    prep_prefix: str,
    seq_prefix: str,
    cohort_id: str,
    trading_days: list[str],
    batch_count: int,
    seq_batch_count: int,
    knowledge_cutoff_date: str = "2026-12-04",
    train_window_days: int = 60,
    test_window_days: int = 21,
) -> tuple[str, dict[str, Any]]:
    """Invoke REAL ml-controller `walk_forward_run(..., oof_producer='colab')` to produce oof_request.json."""
    from routers import walk_forward as wf
    from services import hmm_market_inputs, training_source_preflight, walk_forward_retrain
    from services.formal_feature_contract import R33_PROFILE

    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda *a, **k: {})
    monkeypatch.setattr(
        training_source_preflight,
        "sealed_batch_counts",
        lambda *a, **k: (batch_count, seq_batch_count),
    )
    monkeypatch.setattr(
        wf,
        "_oof_lifecycle_calendar",
        lambda cutoff, **kw: (trading_days, {"cutoff": trading_days[-1], "sequence_gcs_prefix": seq_prefix}),
    )
    monkeypatch.setattr(
        hmm_market_inputs,
        "load_hmm_window_envs",
        lambda window_dates, out: out.update(
            {str(wid): {"status": "not_trained", "reason": "test", "history_days": 0} for wid in window_dates}
        ),
    )

    req_model = wf.WalkForwardRequest(
        start_date=trading_days[0],
        end_date=trading_days[-1],
        train_window_days=train_window_days,
        test_window_days=test_window_days,
        model_profile_schema_version=R33_PROFILE,
        confirm=True,
        concurrent_windows=7,
        cohort_id=cohort_id,
        prep_gcs_prefix=prep_prefix,
        sequence_gcs_prefix=seq_prefix,
        knowledge_cutoff_date=knowledge_cutoff_date,
        research_arms_disabled=True,
        oof_producer="colab",
    )
    resp = asyncio.run(wf.walk_forward_run(req_model))
    assert resp["status"] == "external_requested"
    req_path = str(resp["request_path"])
    req_doc = json.loads(bucket.blob(req_path).download_as_bytes().decode("utf-8"))
    # Controller-generated request must NOT carry manual stage_items/stage_paths.
    assert "stage_items" not in req_doc and "stage_paths" not in req_doc
    return req_path, req_doc


# ---------------------------------------------------------------------------
# Item 2: Poller auto-download list & preflight fail-closed on missing market file
# ---------------------------------------------------------------------------


def test_item2_controller_generated_request_plans_all_market_blocks_and_preflight_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Acceptance test (Item 2):
    - Uses a REAL controller-generated request (no manual stage_items).
    - Fake GCS throws on ANY read outside `plan_stage_objects_for_request`.
    - All 6 market arms (mkt0/mkt9/mkt16/mkt18/mkt16o/mkt18o) build cleanly.
    - Removing ANY class of market file causes `preflight` to fail closed.
    """
    if not (MIRROR_STAGED / "walk_forward/oof_cohorts" / DEC_COHORT_ID / "manifest.json").is_file():
        pytest.skip("Local Dec mirror not available in this environment")
    if not D7_726_STAGE.is_dir():
        pytest.skip("Local d7-726 official_flow stage not available in this environment")

    from app.market_conditioner import ARMS, build_blocks, conditioner_for_arm

    old_man = json.loads((MIRROR_STAGED / "walk_forward/oof_cohorts" / DEC_COHORT_ID / "manifest.json").read_text())
    prep_prefix = old_man["prep_gcs_prefix"]
    seq_prefix = old_man["sequence_gcs_prefix"]
    prep_man = json.loads((MIRROR_STAGED / prep_prefix / "prep/manifest.json").read_text())

    # Build read-only file map from real Dec mirror + d7-726 official_flow (NO writes to mirror!).
    mirror_files: dict[str, Path] = {}
    for root in (MIRROR_STAGED, D7_726_STAGE):
        for p in root.rglob("*"):
            if p.is_file():
                mirror_files.setdefault(p.relative_to(root).as_posix(), p)

    # Create an in-memory overlay bucket for controller `walk_forward_run` to write oof_request.json
    # while reading prep batches from mirror_files.
    written_blobs: dict[str, bytes] = {}

    class _OverlayBucket:
        def blob(self, name: str) -> Any:
            class _B:
                def exists(self) -> bool:
                    return name in written_blobs or name in mirror_files

                def download_as_bytes(self) -> bytes:
                    if name in written_blobs:
                        return written_blobs[name]
                    return mirror_files[name].read_bytes()

                def download_as_text(self, encoding: str = "utf-8") -> str:
                    return self.download_as_bytes().decode(encoding)

                def upload_from_string(self, data: Any, **_kw: Any) -> None:
                    written_blobs[name] = data.encode("utf-8") if isinstance(data, str) else bytes(data)

            return _B()

    cohort_id = "active8-oof-r33-2027-01-item2-ctrl"
    # Build synthetic trading days matching the Dec cohort window span (60 + 21*3 = 123 days).
    win0_start = old_man["windows"][0]["train_range"][0]
    win2_end = old_man["windows"][2]["test_range"][1]
    breadth_doc = json.loads(
        (
            MIRROR_STAGED
            / "finlab/v4/backfill/finlab-v4-3y-r33full-20261204/raw/daily_price_full_vintage/training_breadth.json"
        ).read_text()
    )
    all_days = sorted(item["date"] for item in breadth_doc["sources"])
    sub_days = [d for d in all_days if win0_start <= d <= win2_end]

    req_path, req_doc = _generate_controller_oof_request(
        monkeypatch,
        bucket=_OverlayBucket(),
        prep_prefix=prep_prefix,
        seq_prefix=seq_prefix,
        cohort_id=cohort_id,
        trading_days=sub_days,
        batch_count=len(prep_man["batch_rows"]),
        seq_batch_count=int(old_man["sequence_batch_count"]),
    )
    # Item 6 bonus check: controller ALSO auto-populated expected_rows_per_family & expected_rows_per_fold!
    assert int(req_doc["expected_rows_per_family"]) > 0
    assert isinstance(req_doc["expected_rows_per_fold"], dict) and len(req_doc["expected_rows_per_fold"]) >= 1

    # Write generated request into a tmp file and expose via _LocalMirrorStore.
    req_tmp = tmp_path / "oof_request.json"
    req_tmp.write_text(json.dumps(req_doc, sort_keys=True), encoding="utf-8")
    mirror_files[req_path] = req_tmp
    store = _LocalMirrorStore(mirror_files)

    loaded = load_and_verify_request(store, cohort_id=cohort_id, kind="oof")
    plan, errs = plan_stage_objects_for_request(loaded.request, store)
    assert errs == [], f"Unexpected stage plan errors: {errs}"
    assert len(plan) >= 1850, f"Expected ~1854 staged files including market data, got {len(plan)}"

    # Strict GCS bucket that THROWS on any read outside `plan`!
    us_uri = str(prep_man["global_capture"]["us_component"]["gcs_uri"])
    expected_bucket_name = us_uri.split("/", 3)[2]
    planned_paths = {obj.rel_path: mirror_files[obj.gcs_path] for obj in plan}
    strict_bucket = _StrictPlannedOnlyBucket(name=expected_bucket_name, planned_paths=planned_paths)

    blocks = build_blocks(strict_bucket, prep_man)
    for bname, bval in blocks.items():
        assert isinstance(bval, dict) and not bval.get("error"), f"Block {bname} failed: {bval}"
    for arm in ARMS:
        cond, why = conditioner_for_arm(arm, blocks)
        assert why is None and cond is not None, f"Arm {arm} unavailable: {why}"

    # Now verify removing ANY class of market file causes `preflight` to fail-closed!
    price_root = "finlab/v4/backfill/finlab-v4-3y-r33full-20261204/raw/daily_price_full_vintage"
    chip_root = "finlab/v4/backfill/finlab-v4-3y-r33full-20261204/raw/chip_diversity_full_vintage"
    flow_root = "finlab/v4/backfill/finlab-v4-3y-r33full-20261204/raw/institutional_amount_summary_full_vintage"

    # Build a valid preflight config pointing at prep_man's producer_source_sha.
    env = _make_base_env(tmp_path / "pf_env", monkeypatch=monkeypatch)
    cfg = MonthlyDirectConfig(
        **{
            **env["config"].__dict__,
            "producer_source_sha": str(prep_man["producer_source_sha"]),
            "no_shadow_runs": True,
        }
    )

    sample_breadth = next(k for k in mirror_files if k.startswith(f"{price_root}/official_breadth/"))
    sample_cal = next(k for k in mirror_files if k.startswith(f"{price_root}/official_calendar/"))
    market_classes_to_remove = {
        "breadth_manifest": f"{price_root}/training_breadth.json",
        "breadth_day_file": sample_breadth,
        "calendar_manifest": f"{price_root}/training_calendar.json",
        "calendar_month_file": sample_cal,
        "us_quotes_manifest": f"{price_root}/training_us_quotes.json",
        "us_quote_vix": f"{price_root}/us_quotes/vix.json",
        "us_component_parquet": us_uri.split("/", 3)[3],
        "us_credit_manifest": f"{price_root}/training_us_credit.json",
        "us_credit_hyg": f"{price_root}/us_credit/hyg.json",
        "official_flow_manifest": f"{flow_root}/manifest.json",
        "official_flow_parquet": f"{flow_root}/net_amount.parquet",
        "foreign_net_parquet": f"{chip_root}/foreign_net.parquet",
    }
    for label, drop_path in market_classes_to_remove.items():
        mutated_files = {k: v for k, v in mirror_files.items() if k != drop_path}
        mutated_store = _LocalMirrorStore(mutated_files)
        pre = run_preflight(
            cfg,
            gcs_store=mutated_store,
            cohort_id=cohort_id,
            kind="oof",
            target="formal",
            now_utc=FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            skip_cross_env_guard=True,
        )
        assert not pre.ok, f"Removing {label} ({drop_path}) did NOT fail preflight!"
        assert "stage_items_gcs_missing" in pre.errors, (
            f"Removing {label} expected stage_items_gcs_missing, got {pre.errors}"
        )


def test_item2_full_fit_with_market_challenger_plans_and_fails_closed_on_missing_official_flow(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Item 2 full-fit coverage: full-fit roster with ExtraTrees_MKT16O plans official_flow and fails if missing."""
    ff_models = ("LightGBM", "ExtraTrees", "TabM", "ExtraTrees_MKT16O")
    env = _make_base_env(tmp_path, models_for_equiv=list(ff_models), monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-ffmkt"

    fx = build_full_fit_outbox_fixture(
        tmp_path / "fx_ff", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100
    )
    fx["full_fit_request"]["release_training_contract"]["models"] = list(ff_models)
    _seed_full_fit_gcs_request(bucket, fx)

    pre_ok = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="full_fit",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert pre_ok.ok, pre_ok.errors

    # Delete official_flow parquet -> preflight MUST fail closed!
    flow_pq = "finlab/v4/backfill/test-cap-20261204/raw/institutional_amount_summary_full_vintage/net_amount.parquet"
    assert flow_pq in bucket.objects
    del bucket.objects[flow_pq]
    pre_fail = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="full_fit",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not pre_fail.ok
    assert "stage_items_gcs_missing" in pre_fail.errors


# ---------------------------------------------------------------------------
# Item 4: Preflight additional checks (4 checks)
# ---------------------------------------------------------------------------


def test_item4_preflight_blocks_any_active_runtime_including_cpu(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Item 4.1: Any still-running Colab machine (including CPU / cpu_highmem) fails preflight."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-item4-cpu"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0, 1)
    )
    _seed_oof_gcs_request(bucket, fx)

    cpu_ledger = _make_secure_file(
        env["outside"] / "ledger" / "cpu_highmem_active.jsonl",
        json.dumps(
            {
                "event": "boot_attempt",
                "attempt_id": "cpu-hm-1",
                "ts_utc": FIXED_NOW.isoformat(),
                "taipei_date": "2027-01-03",
                "google_day_date": "2027-01-02",
                "card_id": "1054",
                "accelerator": "cpu_highmem",
                "runtime_id": "rt-cpu-1",
                "transport": "public_api",
            }
        )
        + "\n",
        mode=0o600,
    )
    cfg_cpu = MonthlyDirectConfig(**{**cfg.__dict__, "boot_attempts_ledger": cpu_ledger})
    pre = run_preflight(
        cfg_cpu,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not pre.ok
    assert pre.preboot_checks["boot_ledger_active_runtimes"]["ok"] is False
    assert any("boot_ledger_active_runtime_conflict" in e and "cpu_highmem" in e for e in pre.errors)


def test_item4_preflight_verifies_prep_producer_commit_matches_current(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Item 4.2: Mismatch between prep manifest producer_source_sha and current commit fails preflight."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-item4-prep"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0, 1)
    )
    _seed_oof_gcs_request(bucket, fx)

    # Mutate GCS prep/manifest.json producer_source_sha to a stale commit!
    prep_man_path = f"{fx['oof_request']['prep_gcs_prefix']}/prep/manifest.json"
    stale_prep = copy.deepcopy(fx["prep_manifest"])
    stale_sha = "f" * 40
    stale_prep["producer_source_sha"] = stale_sha
    bucket.put_json(prep_man_path, stale_prep)

    pre = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not pre.ok
    assert pre.preboot_checks["prep_producer_source_sha"]["ok"] is False
    assert any("prep_producer_source_sha_mismatch" in e for e in pre.errors)


def test_item4_preflight_displays_actual_dec_and_jan_cu_caps(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Item 4.3: Preflight reports 400 CU cap in Dec 2026 and 1,200 CU cap in Jan 2027 + both caps explicitly."""
    env = _make_base_env(tmp_path, target_is_shadow=True, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = MonthlyDirectConfig(
        **{**env["config"].__dict__, "estimated_oof_cu": 125.0}
    )
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "shadow-rehearsal-20261231-cu"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0, 1)
    )
    _seed_oof_gcs_request(bucket, fx)

    dec_now = datetime(2026, 12, 31, 12, 0, 0, tzinfo=timezone.utc)
    jan_now = datetime(2027, 1, 3, 12, 0, 0, tzinfo=timezone.utc)

    pre_dec = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        target="shadow",
        now_utc=dec_now,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert pre_dec.ok, pre_dec.errors
    d_dec = pre_dec.cu_plan.to_dict()
    assert d_dec["year_month"] == "2026-12"
    assert d_dec["monthly_total_cu_cap"] == 400.0
    assert d_dec["active_month_cu_cap"] == 400.0
    assert d_dec["december_cu_cap"] == 400.0
    assert d_dec["january_cu_cap"] == 1200.0
    assert d_dec["monthly_cu_caps"]["2026-12"] == 400.0
    assert d_dec["monthly_cu_caps"]["2027-01"] == 1200.0
    assert d_dec["stage_cu_cap_override"] == 400.0

    pre_jan = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        target="shadow",
        now_utc=jan_now,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert pre_jan.ok, pre_jan.errors
    d_jan = pre_jan.cu_plan.to_dict()
    assert d_jan["year_month"] == "2027-01"
    assert d_jan["monthly_total_cu_cap"] == 1200.0
    assert d_jan["december_cu_cap"] == 400.0
    assert d_jan["january_cu_cap"] == 1200.0
    assert d_jan["stage_cu_cap_override"] == 600.0


def test_item4_preflight_fails_closed_when_request_not_at_default_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Item 4.4: Non-default --request-path fails preflight fail-closed before auth consumption."""
    env = _make_base_env(tmp_path, target_is_shadow=True, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "shadow-rehearsal-20261231-path"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0, 1)
    )
    orig_path, _, _ = _seed_oof_gcs_request(bucket, fx)
    alt_path = f"shadow/{cohort}/{orig_path}"
    bucket.put_json(alt_path, fx["oof_request"])

    assert is_canonical_request_path(orig_path, cohort_id=cohort, kind="oof")[0] is True
    assert is_canonical_request_path(alt_path, cohort_id=cohort, kind="oof")[0] is False

    pre_bad = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        target="shadow",
        request_path_override=alt_path,
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not pre_bad.ok
    assert pre_bad.preboot_checks["request_path_canonical"]["ok"] is False
    assert any("request_path_not_default" in e for e in pre_bad.errors)


# ---------------------------------------------------------------------------
# Item 5: Tier table lookup resolves challenger slot aliases to canonical model names
# ---------------------------------------------------------------------------


def test_item5_tier_table_resolves_challenger_aliases_and_only_warns_grade_d(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Item 5: Lowercase challenger aliases (e.g. `et_mkt9`) resolve to canonical names before tier lookup.

    Against the real repo `r33_colab_equivalence_v1.json` with all 30 models (10 families + 20 slot keys),
    warnings MUST contain ONLY the 4 Grade-D models (GNN, PatchTST, TimeXer, iTransformer) and ZERO
    `missing_from_table`! Unknown aliases MUST still fail/warn as `missing_from_table`.
    """
    from services.alpha_model_roster import R33_CHALLENGER_SLOTS, R33_MODELS, R33_RETIRED_CHALLENGER_SLOTS

    official_table = REPO_ROOT / "ml-controller" / "services" / "r33_colab_equivalence_v1.json"
    table_doc = json.loads(official_table.read_text(encoding="utf-8"))
    a100_key = next(k for k in table_doc if k.endswith("|A100"))
    lock_sha = a100_key.split("|", 1)[0]

    env = _make_base_env(tmp_path, target_is_shadow=True, monkeypatch=monkeypatch)
    cfg = MonthlyDirectConfig(
        **{
            **env["config"].__dict__,
            "lock_sha256": lock_sha,
            "equivalence_table_path": None,  # Use official repo table!
        }
    )
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "shadow-2027-01-item5-alias"
    active_slots = sorted(s for s in R33_CHALLENGER_SLOTS if s not in R33_RETIRED_CHALLENGER_SLOTS)
    assert len(R33_MODELS) == 10 and len(active_slots) == 20

    # Direct helper verification
    resolved = resolve_canonical_model_names([*R33_MODELS, *active_slots], repo_root=REPO_ROOT)
    assert "ExtraTrees_MKT9" in resolved and "et_mkt9" not in resolved
    assert len(resolved) == 30

    # End-to-end preflight verification with lowercase slot keys in oof_request.json
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0, 1)
    )
    fx["oof_request"]["models"] = list(R33_MODELS)
    fx["oof_request"]["model_set"] = list(R33_MODELS)
    fx["oof_request"]["challenger_models"] = list(active_slots)
    _seed_oof_gcs_request(bucket, fx)

    pre = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        target="shadow",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert pre.ok, pre.errors
    assert pre.cross_env_guard.get("oof_warn_models") == {
        "GNN": "grade_D",
        "PatchTST": "grade_D",
        "TimeXer": "grade_D",
        "iTransformer": "grade_D",
    }
    assert all("missing_from_table" not in w for w in pre.warnings)

    # Unknown bogus alias MUST still surface as missing_from_table (fail-closed, never ignored)
    guard_bogus = evaluate_a1_cross_env_guard(
        cfg,
        roster_models=[*R33_MODELS, "et_mkt9", "nonexistent_slot_xyz"],
    )
    assert guard_bogus["blocked_models"].get("nonexistent_slot_xyz") == "missing_from_table"
    assert "et_mkt9" not in guard_bogus["blocked_models"]


# ---------------------------------------------------------------------------
# Item 6: OOF Verifier & expected_rows_per_family (SA #8243823758)
# ---------------------------------------------------------------------------


def _build_realistic_prep_and_seq_oof_fixture(
    tmp_path: Path,
    *,
    cohort_id: str = "shadow-rehearsal-20261231-item6",
    producer_sha: str = PRODUCER_SHA,
    runtime: str = RUNTIME_A100,
    include_expected_rows_in_request: bool = True,
    real_layout: bool = True,
    include_challengers: bool = False,
    include_downstream_and_intermediates: bool = False,
) -> dict[str, Any]:
    """Build a self-contained OOF fixture with real prep/source/sequence .npz shards where:
    - Full-pool families (LightGBM, ExtraTrees, TabM, GNN, ALSTM, ModernNCA, MASTER) have 100% canonical prep rows.
    - Sequence families (TimeXer, PatchTST, iTransformer) have FEWER rows (young stocks lack lookback)
      PLUS extra rows (a valid symbol with per-row `markets == 'UNKNOWN'` in source prep, exact origin of 34-42 rows!).
    - When `real_layout=True`, OOF `.npz` files use the REAL Colab/Modal path
      `{prep_gcs_prefix}/oof/{cohort_id}/w{i}/{slug}.npz` (and request omits `artifact_gcs_prefix`/`output_gcs_prefix`).
    - When `include_downstream_and_intermediates=True`, populates BOTH downstream-required manifest files
      (latest-window tree frozen_models, latest-window TabM/GNN universal artifacts/metadata, all-fold
      ModernNCA/MASTER family & challenger metadata) AND local-only runner intermediate files
      (`frozen_models/` earlier window, `manifests/`, `oos/`, `universal/<model>/*.pt`, `oof/*.evidence.json`,
      `oof/*.asof-predictions.json`, `oof/*.*.zip`, `fold_results/w0.json`, `ic_tracking.json`, `ic_history/`,
      `training_call_journal/`).
    """
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from services.alpha_model_roster import R33_MODELS
    from services.formal_feature_contract import FEATURE131_SEMANTIC, R33_PROFILE
    from services.oof_expected_rows import (
        derive_prep_expected_keys_by_fold,
        derive_sequence_expected_keys,
    )

    # Create 600 synthetic trading dates so PatchTST/iTransformer (seq_len=512) & TimeXer (seq_len=168) have real history.
    from datetime import date, timedelta

    cal_days: list[str] = []
    cur = date(2024, 1, 2)
    while len(cal_days) < 600:
        if cur.weekday() < 5:
            cal_days.append(cur.isoformat())
        cur += timedelta(days=1)

    # Test windows: w0 = cal[560..564] (5 days), w1 = cal[565..569] (5 days). Outcomes up to cal[574] exist.
    win_defs = [
        {"window_id": 0, "train_start": cal_days[0], "train_end": cal_days[559], "test_start": cal_days[560], "test_end": cal_days[564]},
        {"window_id": 1, "train_start": cal_days[0], "train_end": cal_days[564], "test_start": cal_days[565], "test_end": cal_days[569]},
    ]

    # 14 symbols:
    # - 11 veteran stocks (S01..S11): full 600-day history, valid LISTED market -> in full-pool, TimeXer, PatchTST, iTransformer.
    # - 1 extra-row veteran stock (S12): full 600-day history, modal LISTED in symbol_market.json,
    #   BUT per-row markets=="UNKNOWN" on test days -> DROPPED by canonical prep, KEPT by TimeXer/PatchTST/iTransformer!
    # - 1 mid-age stock (S13): 250-day history (cal[350:]) -> in full-pool AND TimeXer (seq_len=168), DROPPED by PatchTST/iTransformer (seq_len=512)!
    # - 1 young stock (S14): 80-day history (cal[520:]) -> in full-pool ONLY, DROPPED by ALL 3 sequence models!
    veterans = [f"20{i:02d}" for i in range(1, 12)]
    unknown_mkt_sym = "2012"
    mid_age_sym = "2013"
    young_sym = "2014"
    all_syms = [*veterans, unknown_mkt_sym, mid_age_sym, young_sym]

    sym_start_idx = {s: 0 for s in [*veterans, unknown_mkt_sym]}
    sym_start_idx[mid_age_sym] = 350
    sym_start_idx[young_sym] = 520

    prep_prefix = "universal/canonical_adjusted_v6/test-item6"
    src_prefix = "universal/oof_forward_prep_v2/test-item6"
    seq_prefix = "universal/sequence_long/runs/test-item6"

    bucket = FakeGcsBucket()

    # 1. Build sequence_records_v3 shard
    seq_records = []
    for s in all_syms:
        s0 = sym_start_idx[s]
        ds = cal_days[s0:]
        n = len(ds)
        seq_records.append(
            {
                "symbol": s,
                "dates": ds,
                "open": [100.0] * n,
                "close": [101.0] * n,
            }
        )
    seq_buf = io.BytesIO()
    np.savez_compressed(seq_buf, sequence_records=np.array(seq_records, dtype=object))
    seq_b0_bytes = seq_buf.getvalue()
    seq_b0_path = f"{seq_prefix}/prep/batch_0.npz"
    bucket.put_bytes(seq_b0_path, seq_b0_bytes)
    seq_man = {
        "status": "ready",
        "contract": "sequence_records_v3",
        "output_gcs_prefix": seq_prefix,
        "target_semantic_version": TARGET_SEMANTIC_VERSION,
        "batch_count": 1,
        "output_checksums": {seq_b0_path: sha256_bytes(seq_b0_bytes)},
    }
    seq_man["manifest_checksum"] = hashlib.sha256(
        json.dumps(seq_man, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    bucket.put_json(f"{seq_prefix}/prep/sequence_manifest.json", seq_man)

    # 2. Build features-ready (`src_prefix`) shard + canonical prep (`prep_prefix`) shard
    src_dates, src_syms, src_mkts = [], [], []
    can_dates, can_syms, can_mkts = [], [], []
    test_day_set = set(cal_days[560:570])
    for s in all_syms:
        for d in cal_days[sym_start_idx[s] :]:
            row_mkt = "UNKNOWN" if (s == unknown_mkt_sym and d in test_day_set) else "LISTED"
            src_dates.append(d)
            src_syms.append(s)
            src_mkts.append(row_mkt)
            if row_mkt != "UNKNOWN":
                can_dates.append(d)
                can_syms.append(s)
                can_mkts.append(row_mkt)

    src_buf = io.BytesIO()
    np.savez_compressed(
        src_buf,
        dates=np.array(src_dates),
        symbols=np.array(src_syms),
        markets=np.array(src_mkts),
    )
    src_b0_bytes = src_buf.getvalue()
    src_b0_path = f"{src_prefix}/prep/batch_0.npz"
    bucket.put_bytes(src_b0_path, src_b0_bytes)

    can_buf = io.BytesIO()
    np.savez_compressed(
        can_buf,
        dates=np.array(can_dates),
        symbols=np.array(can_syms),
        markets=np.array(can_mkts),
    )
    can_b0_bytes = can_buf.getvalue()
    can_b0_path = f"{prep_prefix}/prep/batch_0.npz"
    bucket.put_bytes(can_b0_path, can_b0_bytes)

    symbol_market = {s: "LISTED" for s in all_syms}
    bucket.put_json(f"{prep_prefix}/prep/symbol_market.json", symbol_market)

    prep_manifest: dict[str, Any] = {
        "schema_version": "active8-canonical-adjusted-prep-v3",
        "status": "ready",
        "output_gcs_prefix": prep_prefix,
        "source_gcs_prefix": src_prefix,
        "sequence_gcs_prefix": seq_prefix,
        "target_semantic_version": TARGET_SEMANTIC_VERSION,
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "feature_imputation_semantic": FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "roundtrip_cost_bps": 18.0,
        "batch_count": 1,
        "batch_rows": [len(can_dates)],
        "output_checksums": {can_b0_path: sha256_bytes(can_b0_bytes)},
        "source_checksums": {src_b0_path: sha256_bytes(src_b0_bytes)},
        "producer_source_sha": producer_sha,
    }
    prep_manifest["manifest_checksum"] = hashlib.sha256(
        json.dumps(prep_manifest, sort_keys=True).encode("utf-8")
    ).hexdigest()
    bucket.put_json(f"{prep_prefix}/prep/manifest.json", prep_manifest)

    # Derive exact keys per fold for canonical prep & sequence models
    prep_counts, prep_keys = derive_prep_expected_keys_by_fold(
        bucket, prep_gcs_prefix=prep_prefix, windows=win_defs, batch_count=1
    )  # type: ignore[misc]
    seq_keys = derive_sequence_expected_keys(
        bucket,
        prep_gcs_prefix=prep_prefix,
        sequence_gcs_prefix=seq_prefix,
        windows=win_defs,
        models=("TimeXer", "PatchTST", "iTransformer"),
        sequence_batch_count=1,
        profile_schema_version=R33_PROFILE,
    )

    # Sanity check: our synthetic fixture reproduces BOTH fewer rows AND extra UNKNOWN-market rows!
    for fid in ("w0", "w1"):
        assert len(seq_keys["TimeXer"][fid] - prep_keys[fid]) == 5  # unknown_mkt_sym on 5 days!
        assert len(prep_keys[fid] - seq_keys["TimeXer"][fid]) == 5  # young_sym missing!
        assert len(seq_keys["PatchTST"][fid] - prep_keys[fid]) == 5  # unknown_mkt_sym on 5 days!
        assert len(prep_keys[fid] - seq_keys["PatchTST"][fid]) == 10  # young_sym + mid_age_sym missing!

    # 3. Build outbox .npz artifacts & manifest matching those exact key sets!
    outbox_dir = tmp_path / "outbox"
    staged_dir = tmp_path / "staged"
    outbox_dir.mkdir(parents=True, exist_ok=True)
    staged_dir.mkdir(parents=True, exist_ok=True)
    staged_prep_file = staged_dir / prep_prefix / "prep" / "manifest.json"
    staged_prep_file.parent.mkdir(parents=True, exist_ok=True)
    staged_prep_file.write_text(json.dumps(prep_manifest, sort_keys=True), encoding="utf-8")

    vm_files: dict[str, dict[str, str]] = {}
    windows_manifest: list[dict[str, Any]] = []
    downstream_required_paths: set[str] = set()
    local_only_intermediate_paths: set[str] = set()
    seq_man_artifact_checksum = sha256_bytes(bucket.objects[f"{seq_prefix}/prep/sequence_manifest.json"])

    def _write_outbox(rel: str, raw_bytes: bytes) -> str:
        fp = outbox_dir / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(raw_bytes)
        digest = sha256_bytes(raw_bytes)
        vm_files[rel] = {"sha256": digest, "producer_runtime": runtime}
        return digest

    active_challenger_specs: tuple[tuple[str, str], ...] = (
        (("et_mkt9", "ExtraTrees_MKT9"), ("master_resid3", "MASTER_RESID3"))
        if include_challengers
        else ()
    )
    latest_wid = max(int(w["window_id"]) for w in win_defs)

    for w in win_defs:
        wid = int(w["window_id"])
        fid = f"w{wid}"
        fold_version = f"{cohort_id}-{fid}"
        model_metrics: dict[str, Any] = {}
        window_extra: dict[str, Any] = {}
        tree_regs: dict[str, Any] = {}

        for m_idx, model_name in enumerate(R33_MODELS):
            if model_name in seq_keys:
                klist = sorted(seq_keys[model_name][fid])
                cov = round(len(klist) / len(prep_keys[fid]), 6)
            else:
                klist = sorted(prep_keys[fid])
                cov = 1.0
            r_dates = [d for d, _ in klist]
            r_syms = [s for _, s in klist]
            slug = model_name.lower().replace("-", "_")
            art_rel = (
                f"{prep_prefix}/oof/{cohort_id}/{fid}/{slug}.npz"
                if real_layout
                else f"walk_forward/oof_cohorts/{cohort_id}/folds/{fid}/{model_name}.npz"
            )
            raw = make_npz_bytes(
                cohort_id=cohort_id,
                fold_id=fid,
                model_name=model_name,
                dates=r_dates,
                symbols=r_syms,
                feature_semantic=FEATURE131_SEMANTIC,
                imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
                target_semantic=TARGET_SEMANTIC_VERSION,
                producer_source_sha=producer_sha,
                producer_runtime=runtime,
                train_label_known_max=w["train_end"],
                seed=wid * 100 + m_idx,
            )
            art_sha = _write_outbox(art_rel, raw)
            metric_entry: dict[str, Any] = {
                "status": "ready",
                "oof_artifact": art_rel,
                "artifact_checksum": art_sha,
                "coverage": cov,
                "oos_ic": 0.04,
            }

            if include_downstream_and_intermediates or wid == latest_wid or model_name in ("ModernNCA", "MASTER"):
                if model_name in ("LightGBM", "ExtraTrees") and (include_downstream_and_intermediates or wid == latest_wid):
                    ext = "txt" if model_name == "LightGBM" else "npz"
                    model_bytes = (
                        make_valid_lgbm_txt_bytes(model_name, fold_version)
                        if model_name == "LightGBM"
                        else make_valid_extratrees_npz_bytes(model_name, fold_version)
                    )
                    fm_art = f"{prep_prefix}/frozen_models/{slug}/{fold_version}.{ext}"
                    fm_meta = f"{prep_prefix}/frozen_models/{slug}/metadata_{fold_version}.json"
                    fm_art_sha = _write_outbox(fm_art, model_bytes)
                    meta_doc = {
                        "model_name": model_name,
                        "version": fold_version,
                        "artifact_path": fm_art,
                        "artifact_checksum": f"sha256:{fm_art_sha}",
                        "producer_source_sha": producer_sha,
                        "producer_runtime": runtime,
                    }
                    _write_outbox(fm_meta, json.dumps(meta_doc, sort_keys=True).encode("utf-8"))
                    tree_regs[model_name] = {
                        "status": "shadow_source",
                        "promotion_eligible": False,
                        "version": fold_version,
                        "gcs_path": fm_art,
                        "metadata_path": fm_meta,
                        "checksum": f"sha256:{fm_art_sha}",
                    }
                    if wid == latest_wid:
                        downstream_required_paths.update({fm_art, fm_meta})
                    else:
                        local_only_intermediate_paths.update({fm_art, fm_meta})
                elif model_name in ("TabM", "GNN") and (include_downstream_and_intermediates or wid == latest_wid):
                    pt_rel = f"universal/{slug}/{fold_version}.pt"
                    meta_rel = f"universal/{slug}/metadata_{fold_version}.json"
                    pt_sha = _write_outbox(pt_rel, make_valid_pt_bytes())
                    meta_doc = {
                        "model_name": model_name,
                        "version": fold_version,
                        "artifact_path": pt_rel,
                        "checksum": pt_sha,
                        "producer_source_sha": producer_sha,
                        "producer_runtime": runtime,
                    }
                    _write_outbox(meta_rel, json.dumps(meta_doc, sort_keys=True).encode("utf-8"))
                    window_extra[f"{model_name}_result"] = {
                        "status": "ok",
                        "version": fold_version,
                        "artifact_path": pt_rel,
                        "metadata_path": meta_rel,
                        "checksum": pt_sha,
                    }
                    if wid == latest_wid:
                        downstream_required_paths.update({pt_rel, meta_rel})
                    else:
                        local_only_intermediate_paths.update({pt_rel, meta_rel})
                elif model_name in ("ModernNCA", "MASTER"):
                    pt_rel = f"universal/{slug}/{fold_version}.pt"
                    meta_rel = f"universal/{slug}/metadata_{fold_version}.json"
                    pt_sha = None
                    if include_downstream_and_intermediates:
                        pt_sha = _write_outbox(pt_rel, make_valid_pt_bytes())
                        local_only_intermediate_paths.add(pt_rel)
                    meta_doc = {
                        "model_name": model_name,
                        "version": fold_version,
                        **({"artifact_path": pt_rel, "checksum": pt_sha} if pt_sha else {}),
                        "producer_source_sha": producer_sha,
                        "producer_runtime": runtime,
                        "fit_report": {"mode": "fold", "window_id": wid, "median_best_epochs_trained": 7},
                        "metrics": {"median_best_epochs_trained": 7},
                    }
                    _write_outbox(meta_rel, json.dumps(meta_doc, sort_keys=True).encode("utf-8"))
                    metric_entry["metadata_path"] = meta_rel
                    window_extra[f"{model_name}_result"] = {
                        "status": "ok",
                        "version": fold_version,
                        **({"artifact_path": pt_rel, "checksum": pt_sha} if pt_sha else {}),
                        "metadata_path": meta_rel,
                    }
                    # ModernNCA/MASTER fold metadata JSON is read across ALL folds by r33_full_fit_epochs!
                    downstream_required_paths.add(meta_rel)
                elif include_downstream_and_intermediates and model_name == "ALSTM":
                    pt_rel = f"universal/alstm/{fold_version}.pt"
                    _write_outbox(pt_rel, make_valid_pt_bytes())
                    local_only_intermediate_paths.add(pt_rel)
                elif include_downstream_and_intermediates and model_name == "PatchTST":
                    nf_zip_bytes = make_valid_nf_zip_transitional_bytes("PatchTST")
                    nf_zip_sha = sha256_bytes(nf_zip_bytes)
                    nf_zip_rel = f"{prep_prefix}/oof/{cohort_id}/{fid}/patchtst.{nf_zip_sha}.zip"
                    ev_rel = f"{prep_prefix}/oof/{cohort_id}/{fid}/patchtst.evidence.json"
                    asof_rel = f"{prep_prefix}/oof/{cohort_id}/{fid}/patchtst.asof-predictions.json"
                    _write_outbox(nf_zip_rel, nf_zip_bytes)
                    _write_outbox(ev_rel, json.dumps({"model_name": "PatchTST", "fold_id": fid}).encode("utf-8"))
                    _write_outbox(asof_rel, json.dumps({"schema_version": "sequence-asof-predictions-v1", "rows": []}).encode("utf-8"))
                    local_only_intermediate_paths.update({nf_zip_rel, ev_rel, asof_rel})
                elif include_downstream_and_intermediates and model_name == "TimeXer":
                    ev_rel = f"{prep_prefix}/oof/{cohort_id}/{fid}/timexer.evidence.json"
                    _write_outbox(ev_rel, json.dumps({"model_name": "TimeXer", "fold_id": fid}).encode("utf-8"))
                    local_only_intermediate_paths.add(ev_rel)

            model_metrics[model_name] = metric_entry

        ch_metrics: dict[str, Any] = {}
        for ch_idx, (slot, ch_name) in enumerate(active_challenger_specs):
            klist = sorted(prep_keys[fid])
            r_dates = [d for d, _ in klist]
            r_syms = [s for _, s in klist]
            ch_slug = ch_name.lower().replace("-", "_")
            ch_art_rel = (
                f"{prep_prefix}/oof/{cohort_id}/{fid}/{ch_slug}.npz"
                if real_layout
                else f"walk_forward/oof_cohorts/{cohort_id}/folds/{fid}/{ch_name}.npz"
            )
            ch_raw = make_npz_bytes(
                cohort_id=cohort_id,
                fold_id=fid,
                model_name=ch_name,
                dates=r_dates,
                symbols=r_syms,
                feature_semantic=FEATURE131_SEMANTIC,
                imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
                target_semantic=TARGET_SEMANTIC_VERSION,
                producer_source_sha=producer_sha,
                producer_runtime=runtime,
                train_label_known_max=w["train_end"],
                seed=wid * 100 + 50 + ch_idx,
            )
            ch_sha = _write_outbox(ch_art_rel, ch_raw)
            ch_entry: dict[str, Any] = {
                "status": "ready",
                "model": ch_name,
                "oof_artifact": ch_art_rel,
                "artifact_checksum": ch_sha,
                "coverage": 1.0,
                "oos_ic": 0.045,
            }
            if ch_name == "MASTER_RESID3":
                ch_pt_rel = f"universal/{ch_slug}/{fold_version}.pt"
                ch_meta_rel = f"universal/{ch_slug}/metadata_{fold_version}.json"
                ch_pt_sha = None
                if include_downstream_and_intermediates:
                    ch_pt_sha = _write_outbox(ch_pt_rel, make_valid_pt_bytes())
                    local_only_intermediate_paths.add(ch_pt_rel)
                ch_meta_doc = {
                    "model_name": ch_name,
                    "version": fold_version,
                    **({"artifact_path": ch_pt_rel, "checksum": ch_pt_sha} if ch_pt_sha else {}),
                    "producer_source_sha": producer_sha,
                    "producer_runtime": runtime,
                    "variant_challenger": {"alias": ch_name, "base_model": "MASTER"},
                    "fit_report": {"mode": "fold", "window_id": wid, "median_best_epochs_trained": 6},
                    "metrics": {"median_best_epochs_trained": 6},
                }
                _write_outbox(ch_meta_rel, json.dumps(ch_meta_doc, sort_keys=True).encode("utf-8"))
                ch_entry["metadata_path"] = ch_meta_rel
                downstream_required_paths.add(ch_meta_rel)
            ch_metrics[slot] = ch_entry

        if tree_regs:
            window_extra["tree_result"] = {"artifact_registrations": tree_regs}
        if include_downstream_and_intermediates:
            man_int = f"{prep_prefix}/manifests/{fold_version}-tree.json"
            oos_int = f"{prep_prefix}/oos/{fold_version}/tree.npz"
            oos_buf = io.BytesIO()
            np.savez_compressed(oos_buf, group=np.asarray("tree", dtype=str), y_test=np.asarray([0.01], dtype=float))
            fold_res_int = f"walk_forward/oof_cohorts/{cohort_id}/fold_results/{fid}.json"
            journal_int = f"training_call_journal/{fold_version}.json"
            _write_outbox(man_int, json.dumps({"training_run_id": f"{fold_version}-tree"}).encode("utf-8"))
            _write_outbox(oos_int, oos_buf.getvalue())
            _write_outbox(fold_res_int, json.dumps({"window_id": wid, "status": "completed"}).encode("utf-8"))
            _write_outbox(journal_int, json.dumps({"window_id": wid}).encode("utf-8"))
            local_only_intermediate_paths.update({man_int, oos_int, fold_res_int, journal_int})

        windows_manifest.append(
            {
                "window_id": wid,
                "oof_fold_ready": True,
                "train_range": [w["train_start"], w["train_end"]],
                "test_range": [w["test_start"], w["test_end"]],
                "source_prep_gcs_prefix": prep_prefix,
                "source_prep_manifest_checksum": prep_manifest["manifest_checksum"],
                "source_sequence_gcs_prefix": seq_prefix,
                "source_sequence_manifest_checksum": seq_man_artifact_checksum,
                "source_producer_source_sha": producer_sha,
                "model_metrics": model_metrics,
                "challenger_metrics": ch_metrics,
                **window_extra,
            }
        )

    if include_downstream_and_intermediates:
        ic_track = f"{prep_prefix}/ic_tracking.json"
        ic_hist = f"{prep_prefix}/ic_history/2026-12.json"
        _write_outbox(ic_track, json.dumps({"LightGBM": {"oos_ic": 0.04}}).encode("utf-8"))
        _write_outbox(ic_hist, json.dumps({"month": "2026-12"}).encode("utf-8"))
        local_only_intermediate_paths.update({ic_track, ic_hist})

    manifest_doc: dict[str, Any] = {
        "schema_version": "active8-oof-cohort-manifest-v5",
        "generation_mode": "purged_oof",
        "status": "ready",
        "score_semantic_version": "same-market-same-date-average-tie-percentile-rank-v2",
        "cohort_id": cohort_id,
        "start_date": cal_days[0],
        "end_date": cal_days[569],
        "train_window_days": 60,
        "test_window_days": 5,
        "model_set": list(R33_MODELS),
        "model_profile_schema_version": R33_PROFILE,
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "feature_imputation_semantic": FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "target_semantic_version": TARGET_SEMANTIC_VERSION,
        "prep_gcs_prefix": prep_prefix,
        "sequence_gcs_prefix": seq_prefix,
        "sequence_batch_count": 1,
        "prep_manifest": prep_manifest,
        "sequence_manifest": {
            "path": f"{seq_prefix}/prep/sequence_manifest.json",
            "artifact_checksum": sha256_bytes(bucket.objects[f"{seq_prefix}/prep/sequence_manifest.json"]),
            "contract": "sequence_records_v3",
            "target_semantic_version": TARGET_SEMANTIC_VERSION,
            "batch_count": 1,
            "batch_checksums": {"0": sha256_bytes(seq_b0_bytes)},
        },
        "windows": windows_manifest,
        "aggregate": {
            "oof_cohort_ready": True,
            "n_windows_total": len(win_defs),
            "oof_ready_folds": len(win_defs),
            "oof_failed_folds": [],
            "cancelled_challengers": [],
        },
        "producer_runtime": runtime,
    }
    manifest_doc["manifest_checksum"] = hashlib.sha256(
        json.dumps(manifest_doc, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()
    manifest_rel = f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    m_bytes = json.dumps(manifest_doc, sort_keys=True, indent=2).encode("utf-8")
    _write_outbox(manifest_rel, m_bytes)

    oof_req: dict[str, Any] = {
        "cohort_id": cohort_id,
        "models": list(R33_MODELS),
        "model_set": list(R33_MODELS),
        "model_profile_schema_version": R33_PROFILE,
        "prep_gcs_prefix": prep_prefix,
        "sequence_gcs_prefix": seq_prefix,
        "sequence_batch_count": 1,
        "batch_count": 1,
        "windows": win_defs,
        "producer_source_sha": producer_sha,
    }
    if include_challengers:
        oof_req["challenger_models"] = [ch_name for _, ch_name in active_challenger_specs]
    else:
        oof_req["challenger_models_disabled"] = True
    if include_expected_rows_in_request:
        oof_req["expected_rows_per_family"] = sum(prep_counts.values())
        oof_req["expected_rows_per_fold"] = dict(prep_counts)
    req_sha = compute_request_sha256(oof_req)
    oof_req["request_sha256"] = req_sha

    return {
        "cohort_id": cohort_id,
        "outbox_dir": outbox_dir,
        "staged_dir": staged_dir,
        "bucket": bucket,
        "manifest": manifest_doc,
        "manifest_rel_path": manifest_rel,
        "vm_manifest": {"schema_version": "r33-colab-outbox-sha256-v1", "producer_runtime": runtime, "files": vm_files},
        "oof_request": oof_req,
        "oof_request_sha256": req_sha,
        "producer_sha": producer_sha,
        "runtime": runtime,
        "prep_counts": prep_counts,
        "prep_keys": prep_keys,
        "seq_keys": seq_keys,
        "downstream_required_paths": downstream_required_paths,
        "local_only_intermediate_paths": local_only_intermediate_paths,
    }


def test_item6_sequence_exact_derivation_and_fail_closed_mutations(tmp_path: Path) -> None:
    """Item 6 (a) & (c):
    - Sequence models with fewer rows + valid UNKNOWN-market extra rows PASS exact sequence-bundle verification.
    - No manual expected_rows_per_family required (auto-derived from prep shards).
    - Full-pool (TabM / ALSTM / MASTER) missing 1 row -> FAIL-CLOSED!
    - Sequence model (TimeXer / PatchTST) missing 1 derived row or adding 1 bogus row -> FAIL-CLOSED!
    - Any model missing 1 fold -> FAIL-CLOSED!
    - Duplicate (prediction_date, symbol) rows -> FAIL-CLOSED!
    """
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from services.formal_feature_contract import FEATURE131_SEMANTIC

    fx = _build_realistic_prep_and_seq_oof_fixture(tmp_path / "pass", include_expected_rows_in_request=False)
    exec_meta = ExecutionMetadata(
        lock_sha256="2" * 64,
        code_tar_sha256="3" * 64,
        shim_sha256="4" * 64,
        elapsed_s=120.0,
        cu_delta=5.0,
        producer_runtime=fx["runtime"],
        gpu_type="A100",
    )

    verified = verify_oof_outbox(
        outbox_dir=fx["outbox_dir"],
        oof_request=fx["oof_request"],
        expected_request_sha256=fx["oof_request_sha256"],
        vm_sha256_manifest=fx["vm_manifest"],
        code_tar_commit_sha=fx["producer_sha"],
        execution_meta=exec_meta,
        expected_producer_source_sha=fx["producer_sha"],
        expected_producer_runtime=fx["runtime"],
        expected_rows_per_family=None,  # Auto-derived from prep!
        staged_inputs_dir=fx["staged_dir"],
        source_bucket=fx["bucket"],
        repo_root=REPO_ROOT,
    )
    assert verified.sequence_verification_mode == "exact_derived_from_sequence_bundle"
    assert verified.rows_per_family["LightGBM"] == sum(fx["prep_counts"].values())
    assert verified.rows_per_family["ALSTM"] == verified.rows_per_family["LightGBM"]
    assert verified.rows_per_family["MASTER"] == verified.rows_per_family["LightGBM"]
    assert verified.rows_per_family["ModernNCA"] == verified.rows_per_family["LightGBM"]
    assert verified.rows_per_family["PatchTST"] < verified.rows_per_family["LightGBM"]
    assert verified.rows_per_family["TimeXer"] == sum(len(fx["seq_keys"]["TimeXer"][f]) for f in ("w0", "w1"))

    # Negative 1: Full-pool family (ALSTM) missing 1 row -> FAIL-CLOSED!
    fx_fp = _build_realistic_prep_and_seq_oof_fixture(tmp_path / "fp_miss1")
    man_fp = copy.deepcopy(fx_fp["manifest"])
    art_rel = man_fp["windows"][0]["model_metrics"]["ALSTM"]["oof_artifact"]
    klist = sorted(fx_fp["prep_keys"]["w0"])[:-1]
    bad = make_npz_bytes(
        cohort_id=fx_fp["cohort_id"],
        fold_id="w0",
        model_name="ALSTM",
        dates=[d for d, _ in klist],
        symbols=[s for _, s in klist],
        feature_semantic=FEATURE131_SEMANTIC,
        imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
        target_semantic=TARGET_SEMANTIC_VERSION,
        producer_source_sha=fx_fp["producer_sha"],
        producer_runtime=fx_fp["runtime"],
        train_label_known_max=man_fp["windows"][0]["train_range"][1],
    )
    (fx_fp["outbox_dir"] / art_rel).write_bytes(bad)
    fx_fp["vm_manifest"]["files"][art_rel]["sha256"] = sha256_bytes(bad)
    man_fp["windows"][0]["model_metrics"]["ALSTM"]["artifact_checksum"] = sha256_bytes(bad)
    resign_oof_manifest(fx_fp, man_fp)
    with pytest.raises(VerificationError) as exc_fp:
        verify_oof_outbox(
            outbox_dir=fx_fp["outbox_dir"],
            oof_request=fx_fp["oof_request"],
            expected_request_sha256=fx_fp["oof_request_sha256"],
            vm_sha256_manifest=fx_fp["vm_manifest"],
            code_tar_commit_sha=fx_fp["producer_sha"],
            execution_meta=exec_meta,
            expected_producer_source_sha=fx_fp["producer_sha"],
            expected_producer_runtime=fx_fp["runtime"],
            staged_inputs_dir=fx_fp["staged_dir"],
            source_bucket=fx_fp["bucket"],
            repo_root=REPO_ROOT,
        )
    assert exc_fp.value.code == "oof_insufficient_row_coverage"

    # Negative 2: Sequence family (TimeXer) missing 1 derived row -> FAIL-CLOSED!
    fx_seq = _build_realistic_prep_and_seq_oof_fixture(tmp_path / "seq_miss1")
    man_seq = copy.deepcopy(fx_seq["manifest"])
    art_rel = man_seq["windows"][0]["model_metrics"]["TimeXer"]["oof_artifact"]
    klist = sorted(fx_seq["seq_keys"]["TimeXer"]["w0"])[:-1]
    bad_seq = make_npz_bytes(
        cohort_id=fx_seq["cohort_id"],
        fold_id="w0",
        model_name="TimeXer",
        dates=[d for d, _ in klist],
        symbols=[s for _, s in klist],
        feature_semantic=FEATURE131_SEMANTIC,
        imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
        target_semantic=TARGET_SEMANTIC_VERSION,
        producer_source_sha=fx_seq["producer_sha"],
        producer_runtime=fx_seq["runtime"],
        train_label_known_max=man_seq["windows"][0]["train_range"][1],
    )
    (fx_seq["outbox_dir"] / art_rel).write_bytes(bad_seq)
    fx_seq["vm_manifest"]["files"][art_rel]["sha256"] = sha256_bytes(bad_seq)
    man_seq["windows"][0]["model_metrics"]["TimeXer"]["artifact_checksum"] = sha256_bytes(bad_seq)
    resign_oof_manifest(fx_seq, man_seq)
    with pytest.raises(VerificationError) as exc_seq:
        verify_oof_outbox(
            outbox_dir=fx_seq["outbox_dir"],
            oof_request=fx_seq["oof_request"],
            expected_request_sha256=fx_seq["oof_request_sha256"],
            vm_sha256_manifest=fx_seq["vm_manifest"],
            code_tar_commit_sha=fx_seq["producer_sha"],
            execution_meta=exec_meta,
            expected_producer_source_sha=fx_seq["producer_sha"],
            expected_producer_runtime=fx_seq["runtime"],
            staged_inputs_dir=fx_seq["staged_dir"],
            source_bucket=fx_seq["bucket"],
            repo_root=REPO_ROOT,
        )
    assert exc_seq.value.code == "oof_insufficient_row_coverage"

    # Negative 3: Duplicate (prediction_date, symbol) rows in PatchTST -> FAIL-CLOSED!
    fx_dup = _build_realistic_prep_and_seq_oof_fixture(tmp_path / "seq_dup")
    man_dup = copy.deepcopy(fx_dup["manifest"])
    art_rel = man_dup["windows"][0]["model_metrics"]["PatchTST"]["oof_artifact"]
    klist = sorted(fx_dup["seq_keys"]["PatchTST"]["w0"])
    klist_dup = [*klist, klist[0]]
    bad_dup = make_npz_bytes(
        cohort_id=fx_dup["cohort_id"],
        fold_id="w0",
        model_name="PatchTST",
        dates=[d for d, _ in klist_dup],
        symbols=[s for _, s in klist_dup],
        feature_semantic=FEATURE131_SEMANTIC,
        imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
        target_semantic=TARGET_SEMANTIC_VERSION,
        producer_source_sha=fx_dup["producer_sha"],
        producer_runtime=fx_dup["runtime"],
        train_label_known_max=man_dup["windows"][0]["train_range"][1],
    )
    (fx_dup["outbox_dir"] / art_rel).write_bytes(bad_dup)
    fx_dup["vm_manifest"]["files"][art_rel]["sha256"] = sha256_bytes(bad_dup)
    man_dup["windows"][0]["model_metrics"]["PatchTST"]["artifact_checksum"] = sha256_bytes(bad_dup)
    resign_oof_manifest(fx_dup, man_dup)
    with pytest.raises(VerificationError) as exc_dup:
        verify_oof_outbox(
            outbox_dir=fx_dup["outbox_dir"],
            oof_request=fx_dup["oof_request"],
            expected_request_sha256=fx_dup["oof_request_sha256"],
            vm_sha256_manifest=fx_dup["vm_manifest"],
            code_tar_commit_sha=fx_dup["producer_sha"],
            execution_meta=exec_meta,
            expected_producer_source_sha=fx_dup["producer_sha"],
            expected_producer_runtime=fx_dup["runtime"],
            staged_inputs_dir=fx_dup["staged_dir"],
            source_bucket=fx_dup["bucket"],
            repo_root=REPO_ROOT,
        )
    assert exc_dup.value.code == "oof_duplicate_prediction_keys"

    # Negative 4: Missing 1 fold in manifest -> FAIL-CLOSED!
    fx_mf = _build_realistic_prep_and_seq_oof_fixture(tmp_path / "miss_fold")
    man_mf = copy.deepcopy(fx_mf["manifest"])
    man_mf["windows"] = man_mf["windows"][:1]
    man_mf["aggregate"]["n_windows_total"] = 1
    man_mf["aggregate"]["oof_ready_folds"] = 1
    resign_oof_manifest(fx_mf, man_mf)
    with pytest.raises(VerificationError) as exc_mf:
        verify_oof_outbox(
            outbox_dir=fx_mf["outbox_dir"],
            oof_request=fx_mf["oof_request"],
            expected_request_sha256=fx_mf["oof_request_sha256"],
            vm_sha256_manifest=fx_mf["vm_manifest"],
            code_tar_commit_sha=fx_mf["producer_sha"],
            execution_meta=exec_meta,
            expected_producer_source_sha=fx_mf["producer_sha"],
            expected_producer_runtime=fx_mf["runtime"],
            staged_inputs_dir=fx_mf["staged_dir"],
            source_bucket=fx_mf["bucket"],
            repo_root=REPO_ROOT,
        )
    assert exc_mf.value.code in {"oof_missing_fold", "oof_manifest_validation_failed"}


def test_item6_fallback_reads_policy_dynamically_and_warns_below_095(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Item 6 fallback: When sequence bundle is unavailable, min_coverage is read dynamically from
    `model_validation_policy._coverage_policy` (never hardcoded) and warns if < 0.95."""
    from services import model_validation_policy
    from services.active8_oof_cohort_materializer import (
        FEATURE_IMPUTATION_SEMANTIC_VERSION,
        TARGET_SEMANTIC_VERSION,
    )
    from services.formal_feature_contract import FEATURE131_SEMANTIC

    fx = build_oof_outbox_fixture(tmp_path / "fb")
    manifest = copy.deepcopy(fx["manifest"])
    # Make TimeXer have 7/8 rows (0.875 coverage): >= 0.80 (passes) and < 0.95 (warns)!
    art_rel = manifest["windows"][0]["model_metrics"]["TimeXer"]["oof_artifact"]
    short_bytes = make_npz_bytes(
        cohort_id=fx["cohort_id"],
        fold_id="w0",
        model_name="TimeXer",
        dates=["2026-07-01"] * 4 + ["2026-07-02"] * 3,
        symbols=["0050", "2330", "2317", "2454", "0050", "2330", "2317"],
        feature_semantic=FEATURE131_SEMANTIC,
        imputation_semantic=FEATURE_IMPUTATION_SEMANTIC_VERSION,
        target_semantic=TARGET_SEMANTIC_VERSION,
        producer_source_sha=fx["producer_sha"],
        producer_runtime=fx["runtime"],
    )
    (fx["outbox_dir"] / art_rel).write_bytes(short_bytes)
    fx["vm_manifest"]["files"][art_rel]["sha256"] = sha256_bytes(short_bytes)
    manifest["windows"][0]["model_metrics"]["TimeXer"]["artifact_checksum"] = sha256_bytes(short_bytes)
    manifest["windows"][0]["model_metrics"]["TimeXer"]["coverage"] = 0.875
    resign_oof_manifest(fx, manifest)

    exec_meta = ExecutionMetadata(
        lock_sha256="2" * 64,
        code_tar_sha256="3" * 64,
        shim_sha256="4" * 64,
        elapsed_s=10.0,
        cu_delta=1.0,
        producer_runtime=fx["runtime"],
        gpu_type="A100",
    )
    verified = verify_oof_outbox(
        outbox_dir=fx["outbox_dir"],
        oof_request=fx["oof_request"],
        expected_request_sha256=fx["oof_request_sha256"],
        vm_sha256_manifest=fx["vm_manifest"],
        code_tar_commit_sha=fx["producer_sha"],
        execution_meta=exec_meta,
        expected_producer_source_sha=fx["producer_sha"],
        expected_producer_runtime=fx["runtime"],
        expected_rows_per_family=fx["rows_per_fold"] * 3,
        staged_inputs_dir=fx["staged_dir"],
        repo_root=REPO_ROOT,
    )
    assert verified.sequence_verification_mode == "policy_coverage_fallback"
    assert any("oof_sequence_coverage_below_0_95:TimeXer:w0" in w for w in verified.warnings)

    # Dynamically tighten policy threshold to 0.90 -> 0.875 MUST NOW FAIL CLOSED (proves not hardcoded!).
    orig_policy = model_validation_policy._coverage_policy
    monkeypatch.setattr(
        model_validation_policy,
        "_coverage_policy",
        lambda fam, stg, mode: {**orig_policy(fam, stg, mode), "min_coverage": 0.90}
        if fam == "learned_sequence"
        else orig_policy(fam, stg, mode),
    )
    with pytest.raises(VerificationError) as exc_dyn:
        verify_oof_outbox(
            outbox_dir=fx["outbox_dir"],
            oof_request=fx["oof_request"],
            expected_request_sha256=fx["oof_request_sha256"],
            vm_sha256_manifest=fx["vm_manifest"],
            code_tar_commit_sha=fx["producer_sha"],
            execution_meta=exec_meta,
            expected_producer_source_sha=fx["producer_sha"],
            expected_producer_runtime=fx["runtime"],
            expected_rows_per_family=fx["rows_per_fold"] * 3,
            staged_inputs_dir=fx["staged_dir"],
            repo_root=REPO_ROOT,
        )
    assert exc_dyn.value.code == "oof_insufficient_row_coverage"


def test_item6_real_december_formal_oof_counts_dates_symbols_match_exact() -> None:
    """Item 6 (b): Verify real December formal OOF row counts, date counts, and symbol counts ONLY
    (ZERO performance metrics!) against `derive_prep_expected_keys_by_fold` & `derive_sequence_expected_keys`."""
    from services.oof_expected_rows import (
        derive_prep_expected_keys_by_fold,
        derive_sequence_expected_keys,
    )

    cohort_man_path = MIRROR_STAGED / "walk_forward/oof_cohorts" / DEC_COHORT_ID / "manifest.json"
    if not cohort_man_path.is_file():
        pytest.skip("Local Dec mirror not available in this environment")

    c_man = json.loads(cohort_man_path.read_text())
    prep_prefix = c_man["prep_gcs_prefix"]
    seq_prefix = c_man["sequence_gcs_prefix"]

    class _MirrorBucket:
        def blob(self, name: str) -> Any:
            p = MIRROR_STAGED / name

            class _B:
                def exists(self) -> bool:
                    return p.is_file()

                def download_as_bytes(self) -> bytes:
                    return p.read_bytes()

            return _B()

    mb = _MirrorBucket()
    win_defs = [
        {
            "window_id": w["window_id"],
            "test_start": w["test_range"][0],
            "test_end": w["test_range"][1],
        }
        for w in c_man["windows"]
    ]
    prep_counts, prep_keys = derive_prep_expected_keys_by_fold(
        mb, prep_gcs_prefix=prep_prefix, windows=win_defs
    )  # type: ignore[misc]
    # Dec 4 cohort was trained pre-PR#615 (d923ac84d), so pass legacy_nf_unaligned=True for PatchTST/iTransformer.
    seq_keys = derive_sequence_expected_keys(
        mb,
        prep_gcs_prefix=prep_prefix,
        sequence_gcs_prefix=seq_prefix,
        windows=win_defs,
        models=("TimeXer", "PatchTST", "iTransformer"),
        profile_schema_version=c_man["model_profile_schema_version"],
        legacy_nf_unaligned=True,
    )

    # Verify w0..w2 (matching reh-ops-review.md table) AND all 7 folds (row counts, date counts, symbol counts ONLY!).
    assert prep_counts["w0"] == 42748
    assert prep_counts["w1"] == 42901
    assert prep_counts["w2"] == 42784
    assert sum(prep_counts[f"w{i}"] for i in range(3)) == 128433

    for w in c_man["windows"]:
        fid = f"w{w['window_id']}"
        for model_name in c_man["model_set"]:
            art = w["model_metrics"][model_name]["oof_artifact"]
            with np.load(MIRROR_STAGED / art, allow_pickle=True) as d:
                dates_list = d["dates"].astype(str).tolist()
                syms_list = d["symbols"].astype(str).tolist()
            actual_keys = set(zip(dates_list, syms_list))
            assert len(actual_keys) == len(dates_list), f"Duplicate keys in {model_name}:{fid}"
            expected_keys = seq_keys[model_name][fid] if model_name in seq_keys else prep_keys[fid]
            assert len(actual_keys) == len(expected_keys), f"Row count mismatch {model_name}:{fid}"
            assert len({dt for dt, _ in actual_keys}) == len({dt for dt, _ in expected_keys})
            assert len({sy for _, sy in actual_keys}) == len({sy for _, sy in expected_keys})
            assert actual_keys == expected_keys, f"Key set mismatch {model_name}:{fid}"


# ---------------------------------------------------------------------------
# Item 7: Tonight's rehearsal artifact publish compatibility (shadow area)
# ---------------------------------------------------------------------------


def test_item7_rehearsal_artifact_computed_on_d39f8843f_publishes_cleanly_to_shadow(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Item 7 (CR r2 REAL layout): Rehearsal run created on d39f8843f using REAL Colab layout
    (`{prep_gcs_prefix}/oof/<cohort>/w{i}/{slug}.npz`, WITHOUT `artifact_gcs_prefix`/`output_gcs_prefix`
    or `expected_rows_per_family` in request, WITH challengers, WITH downstream-required latest-window
    `frozen_models/` + `universal/{tabm,gnn}/` + all-fold `ModernNCA`/`MASTER` metadata, AND WITH
    local-only intermediate files `frozen_models/` earlier window, `manifests/`, `oos/`,
    `universal/<model>/*.pt`, `oof/*.evidence.json`, `oof/*.asof-predictions.json`, `oof/*.*.zip`,
    `fold_results/w0.json`):
    - Publishes cleanly to `shadow/<cohort>/` (dry-run 0 writes, live upload write-once + readback).
    - Uploads ONLY publish bucket (0 GCS writes for every local-only intermediate file!).
    - Lists every local-only intermediate file in `execution_receipt.json` with `path`, `sha256`, `bytes`.
    - Passes `shadow-readback`, `_oof_forward_parent_contract`, AND `r33_full_fit_epochs`!
    """
    from routers.walk_forward import _oof_forward_parent_contract
    from services import r33_full_fit_epochs

    rehearsal_producer_sha = "d39f8843fb6ef80fa1dea7abb53e8577399ac775"
    cohort = "shadow-rehearsal-20261231-a"

    env = _make_base_env(tmp_path, target_is_shadow=True, monkeypatch=monkeypatch)
    cfg = MonthlyDirectConfig(
        **{
            **env["config"].__dict__,
            "producer_source_sha": rehearsal_producer_sha,
        }
    )
    fx = _build_realistic_prep_and_seq_oof_fixture(
        tmp_path / "reh_fx",
        cohort_id=cohort,
        producer_sha=rehearsal_producer_sha,
        runtime=RUNTIME_A100,
        include_expected_rows_in_request=False,  # Real rehearsal request has NO expected_rows_per_family!
        real_layout=True,
        include_challengers=True,
        include_downstream_and_intermediates=True,
    )
    assert "artifact_gcs_prefix" not in fx["oof_request"]
    assert "output_gcs_prefix" not in fx["oof_request"]
    assert fx["downstream_required_paths"]
    assert fx["local_only_intermediate_paths"]

    bucket: FakeGcsBucket = fx["bucket"]
    store = FakeGcsStore(bucket)

    req_path = f"walk_forward/oof_cohorts/{cohort}/oof_request.json"
    bucket.put_json(req_path, fx["oof_request"])
    run_key = derive_run_key(cohort, "oof", fx["oof_request_sha256"])

    # Materialize post-run `runs_shadow/<run_key>/` exactly as left by d39f8843f AFTER stage/inputs cleanup!
    rdir = run_dir_for(cfg.runs_root, run_key)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    write_or_verify_target_lock(
        rdir,
        target="shadow",
        cohort_id=cohort,
        run_key=run_key,
        request_kind="oof",
        request_sha256=fx["oof_request_sha256"],
        request_path=req_path,
        now_utc=FIXED_NOW,
    )
    sdir = saved_inputs_dir(rdir)
    sdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    req_bytes = json.dumps(fx["oof_request"], sort_keys=True).encode("utf-8")
    atomic_write_bytes_0600(sdir / "request.json", req_bytes)
    prep_rel = f"{fx['oof_request']['prep_gcs_prefix']}/prep/manifest.json"
    prep_bytes = bucket.objects[prep_rel]
    atomic_write_bytes_0600(sdir / prep_rel, prep_bytes)
    atomic_write_json_0600(
        saved_inputs_manifest_path(rdir),
        {
            "schema_version": "r33-monthly-direct-saved-inputs-v1",
            "cohort_id": cohort,
            "run_key": run_key,
            "request_kind": "oof",
            "request_path": req_path,
            "request_sha256": fx["oof_request_sha256"],
            "saved_request_file": "request.json",
            "saved_request_bytes_sha256": sha256_bytes_hex(req_bytes),
            "prep_manifest_gcs_path": prep_rel,
            "prep_manifest_bytes_sha256": sha256_bytes_hex(prep_bytes),
        },
    )
    atomic_write_json_0600(
        rdir / "run.json",
        {
            "run_key": run_key,
            "producer_source_sha": rehearsal_producer_sha,
            "lock_sha256": cfg.lock_sha256,
            "code_tar_sha256": "c" * 64,
            "shim_sha256": cfg.shim_sha256,
            "elapsed_s": 3600.0,
            "cu_delta": 12.0,
        },
    )
    atomic_write_json_0600(rdir / "vm_sha256_manifest.json", fx["vm_manifest"])
    # Copy outbox files; deliberately do NOT create stage/inputs (cleaned up after Colab run!).
    import shutil

    shutil.copytree(fx["outbox_dir"], rdir / "outbox")
    assert not (rdir / "stage" / "inputs").exists()
    bucket.write_calls.clear()

    # Step 1: Verify-only publish (dry-run) -> 0 GCS writes, passes WITHOUT --expected-rows-per-family!
    dry = run_publish(
        cfg,
        run_key=run_key,
        upload=False,
        requested_target="shadow",
        gcs_store=store,
        bucket=bucket,
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW,
    )
    assert dry.ok and dry.dry_run
    assert dry.target == "shadow" and dry.shadow_prefix == f"shadow/{cohort}"
    assert bucket.write_calls == []

    # Step 2: Live upload to shadow area -> writes ONLY under shadow/<cohort>/, 0 writes under formal prefix,
    # and ZERO writes for every local-only intermediate file!
    live = run_publish(
        cfg,
        run_key=run_key,
        upload=True,
        requested_target="shadow",
        gcs_store=store,
        bucket=bucket,
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW,
    )
    assert live.ok and not live.dry_run
    assert live.publish_result.uploaded_targets
    assert all(p.startswith(f"shadow/{cohort}/") for p in live.publish_result.uploaded_targets)
    assert not any(p.startswith("walk_forward/") for p in bucket.write_calls)

    uploaded_rel = {
        p[len(f"shadow/{cohort}/"):]
        for p in live.publish_result.uploaded_targets
    }
    # Every downstream-required artifact WAS uploaded!
    for req_p in fx["downstream_required_paths"]:
        assert req_p in uploaded_rel, f"Missing downstream-required upload: {req_p}"
    # ZERO local-only intermediate files were uploaded (0 GCS writes)!
    for int_p in fx["local_only_intermediate_paths"]:
        assert int_p not in uploaded_rel, f"Intermediate file must NOT be uploaded: {int_p}"
        assert f"shadow/{cohort}/{int_p}" not in bucket.write_calls
        assert int_p not in bucket.write_calls

    # Execution receipt records every local-only intermediate file with path, sha256, bytes!
    receipt_doc = json.loads(live.receipt_path.read_text(encoding="utf-8"))
    assert receipt_doc["local_only_intermediate_count"] == len(fx["local_only_intermediate_paths"])
    recorded_by_path = {entry["path"]: entry for entry in receipt_doc["local_only_intermediate_files"]}
    assert set(recorded_by_path) == fx["local_only_intermediate_paths"]
    for int_p, entry in recorded_by_path.items():
        disk_raw = (rdir / "outbox" / int_p).read_bytes()
        assert entry["sha256"] == sha256_bytes(disk_raw)
        assert entry["bytes"] == len(disk_raw)
        assert int_p not in receipt_doc["file_sha256_map"]

    # Step 3: shadow-readback confirms published shadow manifest & receipt are readable by real controller!
    rb = run_shadow_readback(
        shadow_prefix=f"shadow/{cohort}",
        cohort_id=cohort,
        kind="oof",
        repo_root=REPO_ROOT,
        bucket=bucket,
    )
    assert rb.ok, rb.to_dict()

    # Step 4: Prove real controller downstream consumers pass against the uploaded shadow objects!
    from scripts.r33_colab.monthly_direct.shadow_readback import _ReadOnlyShadowBucket

    ro_shadow = _ReadOnlyShadowBucket(bucket, shadow_prefix=f"shadow/{cohort}")
    published_manifest = json.loads(
        ro_shadow.blob(f"walk_forward/oof_cohorts/{cohort}/manifest.json").download_as_text()
    )
    parent_contract = _oof_forward_parent_contract(
        ro_shadow,
        published_manifest,
        expected_producer_source_sha=rehearsal_producer_sha,
    )
    assert parent_contract["ready"] is True, parent_contract
    resolved_epochs = r33_full_fit_epochs.resolve_fold_early_stop_epochs(
        manifest=published_manifest,
        models=("ModernNCA", "MASTER", "MASTER_RESID3"),
        read_json=r33_full_fit_epochs.bucket_json_reader(ro_shadow),
        min_folds=2,
    )
    assert resolved_epochs["ModernNCA"]["epochs"] == 7
    assert resolved_epochs["MASTER"]["epochs"] == 7
    assert resolved_epochs["MASTER_RESID3"]["epochs"] == 6


# ---------------------------------------------------------------------------
# CR r1 Fixes: Must-Fix 1-5 & Required Suggestions 1 & 3
# ---------------------------------------------------------------------------

_CR1_POISON_HITS: list[str] = []


def _cr1_record_poison(tag: str, marker_file: str = "") -> str:
    _CR1_POISON_HITS.append(tag)
    if marker_file:
        Path(marker_file).write_text(f"EXECUTED:{tag}", encoding="utf-8")
    return f"POISON:{tag}"


class _Cr1PoisonPayload:
    def __init__(self, tag: str, marker_file: str = "") -> None:
        self.tag = tag
        self.marker_file = marker_file

    def __reduce__(self) -> tuple[Any, tuple[str, str]]:
        return (_cr1_record_poison, (self.tag, self.marker_file))


class _Cr1EvilDict(dict):
    pass


class _Cr1EvilStr(str):
    pass


def _make_poison_prep_npz(tag: str, marker_file: str = "") -> bytes:
    arr = np.empty((2,), dtype=object)
    arr[0] = _Cr1PoisonPayload(tag, marker_file)
    arr[1] = "2026-07-01"
    syms = np.asarray(["2330", "2317"], dtype=str)
    buf = io.BytesIO()
    np.savez_compressed(buf, dates=arr, symbols=syms)
    return buf.getvalue()


def _make_poison_sequence_npz(tag: str, marker_file: str = "") -> bytes:
    arr = np.empty((1,), dtype=object)
    arr[0] = {"symbol": "2330", "close": [100.0], "poison": _Cr1PoisonPayload(tag, marker_file)}
    buf = io.BytesIO()
    np.savez_compressed(buf, sequence_records=arr)
    return buf.getvalue()


def test_cr1_mf1_load_sequence_records_npz_restricted_security_and_real_dec_parity(
    tmp_path: Path,
) -> None:
    """CR r1 Must-Fix 1: Restricted sequence_records reader allows ONLY numpy reconstruct + plain
    dict/list/tuple/str/int/float/bool/None, blocks arbitrary callables & subclasses, and matches
    real December sequence_records shards identically to np.load."""
    import pickle
    import zipfile
    from services.oof_npz_safe import load_sequence_records_npz

    _CR1_POISON_HITS.clear()
    marker = tmp_path / "seq_poison_marker.txt"

    # 1. Poison callable inside sequence_records dict -> blocked BEFORE execution!
    poison_raw = _make_poison_sequence_npz("seq_direct", str(marker))
    with pytest.raises(pickle.UnpicklingError, match="forbidden_global"):
        load_sequence_records_npz(poison_raw)
    assert _CR1_POISON_HITS == []
    assert not marker.exists()

    # 2. Subclass of dict / str inside sequence_records -> rejected!
    evil_dict_arr = np.empty((1,), dtype=object)
    evil_dict_arr[0] = _Cr1EvilDict({"symbol": "2330"})
    buf = io.BytesIO()
    np.savez_compressed(buf, sequence_records=evil_dict_arr)
    with pytest.raises((pickle.UnpicklingError, ValueError)):
        load_sequence_records_npz(buf.getvalue())

    evil_str_arr = np.empty((1,), dtype=object)
    evil_str_arr[0] = {"symbol": _Cr1EvilStr("2330")}
    buf2 = io.BytesIO()
    np.savez_compressed(buf2, sequence_records=evil_str_arr)
    with pytest.raises((pickle.UnpicklingError, ValueError)):
        load_sequence_records_npz(buf2.getvalue())

    # 3. Non-dict top-level element -> rejected!
    non_dict_arr = np.empty((1,), dtype=object)
    non_dict_arr[0] = ["not", "a", "dict"]
    buf3 = io.BytesIO()
    np.savez_compressed(buf3, sequence_records=non_dict_arr)
    with pytest.raises(ValueError, match="oof_npz_sequence_non_dict_element"):
        load_sequence_records_npz(buf3.getvalue())

    # 4. Zip-slip & missing key -> rejected!
    zbuf = io.BytesIO()
    with zipfile.ZipFile(zbuf, "w") as zf:
        zf.writestr("../evil.npy", b"abc")
    with pytest.raises(ValueError, match="oof_npz_invalid_member"):
        load_sequence_records_npz(zbuf.getvalue())

    ok_buf = io.BytesIO()
    np.savez_compressed(ok_buf, other=np.asarray([1, 2, 3]))
    with pytest.raises(ValueError, match="oof_npz_missing_keys:sequence_records"):
        load_sequence_records_npz(ok_buf.getvalue())

    # 5. Valid plain dict/list/tuple/str/int/float/bool/None round-trips cleanly!
    valid_rec = {
        "symbol": "2330",
        "dates": ["2026-07-01", "2026-07-02"],
        "close": [100.5, 101.0],
        "meta": {"ok": True, "count": 2, "note": None, "pair": (1, 2)},
    }
    v_arr = np.empty((1,), dtype=object)
    v_arr[0] = valid_rec
    vbuf = io.BytesIO()
    np.savez_compressed(vbuf, sequence_records=v_arr)
    loaded = load_sequence_records_npz(vbuf.getvalue())
    assert loaded == [valid_rec]

    # 6. Parity check against ALL real December sequence_records shards (when mirror is present).
    cohort_man_path = MIRROR_STAGED / "walk_forward/oof_cohorts" / DEC_COHORT_ID / "manifest.json"
    if cohort_man_path.is_file():
        c_man = json.loads(cohort_man_path.read_text())
        seq_shards = sorted((MIRROR_STAGED / c_man["sequence_gcs_prefix"] / "prep").glob("batch_*.npz"))
        assert seq_shards
        for sh in seq_shards:
            safe_rows = load_sequence_records_npz(sh)
            with np.load(sh, allow_pickle=True) as ref:
                ref_rows = ref["sequence_records"].tolist()
            assert len(safe_rows) == len(ref_rows)
            for sr, rr in zip(safe_rows, ref_rows):
                assert sr.keys() == rr.keys()
                assert len(sr.get("dates") or ()) == len(rr.get("dates") or ())
                assert len(sr.get("close") or ()) == len(rr.get("close") or ())


@pytest.mark.parametrize("target_lane", ["prep", "sequence"])
@pytest.mark.parametrize("listed_in_vm_manifest", [False, True])
def test_cr1_mf1_poison_npz_in_colab_outbox_never_executes_for_prep_and_sequence(
    tmp_path: Path,
    target_lane: str,
    listed_in_vm_manifest: bool,
) -> None:
    """CR r1 Must-Fix 1: Placing a malicious marker-executing .npz in Colab's outbox at EITHER
    the prep path OR the sequence path (whether unlisted or declared in vm_sha256_manifest):
    (a) NEVER executes the marker code; (b) fails verification cleanly."""
    _CR1_POISON_HITS.clear()
    marker = tmp_path / f"poison_{target_lane}_{listed_in_vm_manifest}.marker"

    fx = _build_realistic_prep_and_seq_oof_fixture(
        tmp_path / f"fx_{target_lane}_{listed_in_vm_manifest}",
        cohort_id="cohort-poison-outbox",
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        include_expected_rows_in_request=False,
    )
    prep_prefix = fx["oof_request"]["prep_gcs_prefix"]
    seq_prefix = fx["oof_request"]["sequence_gcs_prefix"]
    if target_lane == "prep":
        rel_poison = f"{prep_prefix}/prep/batch_0.npz"
        poison_bytes = _make_poison_prep_npz(f"outbox_{target_lane}", str(marker))
    else:
        rel_poison = f"{seq_prefix}/prep/batch_0.npz"
        poison_bytes = _make_poison_sequence_npz(f"outbox_{target_lane}", str(marker))

    # Plant the poison .npz INSIDE Colab's outbox_dir!
    poison_path = fx["outbox_dir"] / rel_poison
    poison_path.parent.mkdir(parents=True, exist_ok=True)
    poison_path.write_bytes(poison_bytes)

    vm_man = copy.deepcopy(fx["vm_manifest"])
    if listed_in_vm_manifest:
        vm_man["files"][rel_poison] = {
            "sha256": sha256_bytes(poison_bytes),
            "producer_runtime": fx["runtime"],
        }

    exec_meta = ExecutionMetadata(
        lock_sha256="2" * 64,
        code_tar_sha256="3" * 64,
        shim_sha256="4" * 64,
        elapsed_s=10.0,
        cu_delta=1.0,
        producer_runtime=fx["runtime"],
        gpu_type="A100",
    )
    with pytest.raises(VerificationError) as exc_info:
        verify_oof_outbox(
            outbox_dir=fx["outbox_dir"],
            oof_request=fx["oof_request"],
            expected_request_sha256=fx["oof_request_sha256"],
            vm_sha256_manifest=vm_man,
            code_tar_commit_sha=fx["producer_sha"],
            execution_meta=exec_meta,
            expected_producer_source_sha=fx["producer_sha"],
            expected_producer_runtime=fx["runtime"],
            staged_inputs_dir=fx["staged_dir"],
            source_bucket=fx["bucket"],
            repo_root=REPO_ROOT,
        )
    assert exc_info.value.code in {
        "outbox_unexpected_files",
        "outbox_path_outside_allowed_prefix",
    }
    assert _CR1_POISON_HITS == []
    assert not marker.exists()


@pytest.mark.parametrize("target_lane", ["prep", "sequence"])
def test_cr1_mf1_poison_npz_in_trusted_source_never_executes_and_fails_cleanly(
    tmp_path: Path,
    target_lane: str,
) -> None:
    """Defense-in-depth (Must-Fix 1): Even if a poisoned .npz were placed directly inside trusted
    source_bucket at prep or sequence path, safe loaders block it WITHOUT executing marker code."""
    _CR1_POISON_HITS.clear()
    marker = tmp_path / f"poison_src_{target_lane}.marker"

    fx = _build_realistic_prep_and_seq_oof_fixture(
        tmp_path / f"src_fx_{target_lane}",
        cohort_id="cohort-poison-source",
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        include_expected_rows_in_request=False,
    )
    bucket: FakeGcsBucket = fx["bucket"]
    if target_lane == "prep":
        rel = f"{fx['oof_request']['prep_gcs_prefix']}/prep/batch_0.npz"
        bucket.put_bytes(rel, _make_poison_prep_npz("src_prep", str(marker)))
    else:
        rel = f"{fx['oof_request']['sequence_gcs_prefix']}/prep/batch_0.npz"
        bucket.put_bytes(rel, _make_poison_sequence_npz("src_seq", str(marker)))

    exec_meta = ExecutionMetadata(
        lock_sha256="2" * 64,
        code_tar_sha256="3" * 64,
        shim_sha256="4" * 64,
        elapsed_s=10.0,
        cu_delta=1.0,
        producer_runtime=fx["runtime"],
        gpu_type="A100",
    )
    with pytest.raises(VerificationError) as exc_info:
        verify_oof_outbox(
            outbox_dir=fx["outbox_dir"],
            oof_request=fx["oof_request"],
            expected_request_sha256=fx["oof_request_sha256"],
            vm_sha256_manifest=fx["vm_manifest"],
            code_tar_commit_sha=fx["producer_sha"],
            execution_meta=exec_meta,
            expected_producer_source_sha=fx["producer_sha"],
            expected_producer_runtime=fx["runtime"],
            staged_inputs_dir=fx["staged_dir"],
            source_bucket=bucket,
            repo_root=REPO_ROOT,
        )
    expected_code = (
        "oof_prep_bundle_read_failed" if target_lane == "prep" else "oof_sequence_bundle_read_failed"
    )
    assert exc_info.value.code == expected_code
    assert _CR1_POISON_HITS == []
    assert not marker.exists()


def test_cr1_mf2_modal_oof_producer_zero_prep_downloads_and_unchanged_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r1 Must-Fix 2: `oof_producer='modal'` performs 0 prep shard downloads, omits Colab
    expected_rows fields, and dispatches normally even if a prep shard in GCS is corrupted."""
    from routers import walk_forward as wf
    from services import hmm_market_inputs, modal_client, training_source_preflight, walk_forward_retrain
    from services.formal_feature_contract import R33_PROFILE

    prep_prefix = "universal/prep/canonical_modal_test"
    seq_prefix = "universal/sequence_long/runs/modal_test"
    downloaded_paths: list[str] = []
    dispatched_payloads: list[dict[str, Any]] = []

    class _CorruptPrepBucket:
        def blob(self, name: str) -> Any:
            class _B:
                def exists(self) -> bool:
                    return name in {
                        f"{prep_prefix}/prep/manifest.json",
                        f"{prep_prefix}/prep/batch_0.npz",
                    }

                def download_as_bytes(self) -> bytes:
                    downloaded_paths.append(name)
                    if name.endswith("manifest.json"):
                        return json.dumps({"batch_count": 1}).encode("utf-8")
                    return b"NOT-A-VALID-ZIP-CORRUPT-PREP-SHARD"

            return _B()

    async def _fake_spawn(payload: dict[str, Any]) -> Any:
        dispatched_payloads.append(copy.deepcopy(payload))

        class _Call:
            object_id = "fc-modal-test-001"

        return _Call()

    trading_days = [f"2026-{(i // 20) + 1:02d}-{(i % 20) + 1:02d}" for i in range(100)]
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: _CorruptPrepBucket())
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda *a, **k: {})
    monkeypatch.setattr(training_source_preflight, "sealed_batch_counts", lambda *a, **k: (1, 1))
    monkeypatch.setattr(
        wf,
        "_oof_lifecycle_calendar",
        lambda cutoff, **kw: (trading_days, {"cutoff": trading_days[-1], "sequence_gcs_prefix": seq_prefix}),
    )
    monkeypatch.setattr(
        hmm_market_inputs,
        "load_hmm_window_envs",
        lambda window_dates, out: out.update(
            {str(wid): {"status": "not_trained", "reason": "test", "history_days": 0} for wid in window_dates}
        ),
    )
    monkeypatch.setattr(modal_client, "spawn_walk_forward_orchestrator", _fake_spawn)

    req_model = wf.WalkForwardRequest(
        start_date=trading_days[0],
        end_date=trading_days[-1],
        train_window_days=60,
        test_window_days=21,
        model_profile_schema_version=R33_PROFILE,
        confirm=True,
        concurrent_windows=1,
        cohort_id="cohort-modal-zero-impact",
        prep_gcs_prefix=prep_prefix,
        sequence_gcs_prefix=seq_prefix,
        knowledge_cutoff_date="2026-12-04",
        research_arms_disabled=True,
        oof_producer="modal",
    )
    resp = asyncio.run(wf.walk_forward_run(req_model))
    assert resp["status"] == "spawned"
    assert downloaded_paths == []
    assert len(dispatched_payloads) == 1
    assert "expected_rows_per_family" not in dispatched_payloads[0]
    assert "expected_rows_per_fold" not in dispatched_payloads[0]


@pytest.mark.parametrize(
    "bad_model",
    ["et_mkt99", "lgbm_mkt9", "ET_MKT9"],
)
def test_cr1_mf4_unknown_retired_and_wrong_case_models_blocked_in_preflight(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    bad_model: str,
) -> None:
    """CR r1 Must-Fix 4: Unknown (`et_mkt99`), retired (`lgbm_mkt9`), and wrong-case (`ET_MKT9`)
    model names MUST fail closed in preflight with `unknown_roster_models:...`."""
    env = _make_base_env(tmp_path, target_is_shadow=True, monkeypatch=monkeypatch)
    cfg = env["config"]
    cohort = "shadow-2027-01-bad-model"
    fx = build_oof_outbox_fixture(tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100)
    fx["oof_request"]["challenger_models"] = [bad_model]
    bucket = FakeGcsBucket()
    _seed_oof_gcs_request(bucket, fx)
    store = FakeGcsStore(bucket)

    rep = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        target="shadow",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not rep.ok
    assert any(f"unknown_roster_models:{bad_model}" in e for e in rep.errors), rep.errors


def test_cr1_mf5_roster_import_failure_fails_closed_instead_of_shrinking_stage_list(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r1 Must-Fix 5: Failing to import `services.alpha_model_roster` raises ImportError
    (fail-closed) instead of silently swallowing the exception and dropping market files."""
    from services.formal_feature_contract import R33_PROFILE

    req_payload = {
        "cohort_id": "cohort-roster-fail",
        "models": ["LightGBM"],
        "model_profile_schema_version": R33_PROFILE,
        "prep_gcs_prefix": "universal/prep/canonical_test",
    }
    req_sha = compute_request_sha256(req_payload)
    req = ExternalRequest(
        cohort_id="cohort-roster-fail",
        request_kind="oof",
        request_path="walk_forward/oof_cohorts/cohort-roster-fail/oof_request.json",
        request_sha256=req_sha,
        run_key=derive_run_key("cohort-roster-fail", "oof", req_sha),
        candidate_models=("LightGBM",),
        payload={**req_payload, "request_sha256": req_sha},
    )
    bucket = FakeGcsBucket()
    bucket.put_json(req.request_path, req.payload)
    store = FakeGcsStore(bucket)

    monkeypatch.setitem(sys.modules, "services.alpha_model_roster", None)
    with pytest.raises(ImportError):
        plan_stage_objects_for_request(req, store)


@pytest.mark.parametrize("missing_meta", ["symbol_market.json", "feature_names.json"])
def test_cr1_s1_missing_symbol_market_or_feature_names_blocks_preflight_and_names_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    missing_meta: str,
) -> None:
    """CR r1 Required Suggestion 1 + Must-Fix 3: Missing `prep/symbol_market.json` or
    `prep/feature_names.json` MUST block preflight BEFORE boot and explicitly name the missing file."""
    env = _make_base_env(tmp_path, target_is_shadow=True, monkeypatch=monkeypatch)
    cfg = env["config"]
    cohort = "shadow-2027-01-s1-meta"
    fx = build_oof_outbox_fixture(tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100)
    bucket = FakeGcsBucket()
    _seed_oof_gcs_request(bucket, fx)
    prep_prefix = fx["oof_request"]["prep_gcs_prefix"]
    target_rel = f"{prep_prefix}/prep/{missing_meta}"
    assert target_rel in bucket.objects

    store = FakeGcsStore(bucket)
    pre_ok = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        target="shadow",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert pre_ok.ok, pre_ok.errors

    # Delete the required prep metadata file -> preflight MUST fail closed AND name it!
    del bucket.objects[target_rel]
    pre_bad = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        target="shadow",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not pre_bad.ok
    assert "stage_items_gcs_missing" in pre_bad.errors
    assert any(
        e.startswith("stage_items_missing_files:") and target_rel in e for e in pre_bad.errors
    ), pre_bad.errors


@pytest.mark.parametrize(
    "failure_mode",
    ["corrupt_shard", "missing_declared_shard", "corrupt_sequence_manifest", "missing_symbol_market"],
)
def test_cr1_s3_unreadable_sequence_bundle_fails_explicitly_without_coverage_fallback(
    tmp_path: Path,
    failure_mode: str,
) -> None:
    """CR r1 Required Suggestion 3: Whenever sequence bundle files exist or are declared in
    sequence_manifest.json yet fail to read/parse, verify_oof_outbox MUST fail explicitly with
    `oof_sequence_bundle_read_failed` — NEVER silently fall back to coverage threshold!"""
    fx = _build_realistic_prep_and_seq_oof_fixture(
        tmp_path / f"s3_{failure_mode}",
        cohort_id=f"cohort-s3-{failure_mode}",
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        include_expected_rows_in_request=False,
    )
    bucket: FakeGcsBucket = fx["bucket"]
    prep_prefix = fx["oof_request"]["prep_gcs_prefix"]
    seq_prefix = fx["oof_request"]["sequence_gcs_prefix"]

    if failure_mode == "corrupt_shard":
        bucket.put_bytes(f"{seq_prefix}/prep/batch_0.npz", b"CORRUPT-NOT-A-ZIP")
    elif failure_mode == "missing_declared_shard":
        del bucket.objects[f"{seq_prefix}/prep/batch_0.npz"]
    elif failure_mode == "corrupt_sequence_manifest":
        bucket.put_bytes(f"{seq_prefix}/prep/sequence_manifest.json", b"{not-valid-json")
    elif failure_mode == "missing_symbol_market":
        del bucket.objects[f"{prep_prefix}/prep/symbol_market.json"]

    exec_meta = ExecutionMetadata(
        lock_sha256="2" * 64,
        code_tar_sha256="3" * 64,
        shim_sha256="4" * 64,
        elapsed_s=10.0,
        cu_delta=1.0,
        producer_runtime=fx["runtime"],
        gpu_type="A100",
    )
    with pytest.raises(VerificationError) as exc_info:
        verify_oof_outbox(
            outbox_dir=fx["outbox_dir"],
            oof_request=fx["oof_request"],
            expected_request_sha256=fx["oof_request_sha256"],
            vm_sha256_manifest=fx["vm_manifest"],
            code_tar_commit_sha=fx["producer_sha"],
            execution_meta=exec_meta,
            expected_producer_source_sha=fx["producer_sha"],
            expected_producer_runtime=fx["runtime"],
            staged_inputs_dir=fx["staged_dir"],
            source_bucket=bucket,
            repo_root=REPO_ROOT,
        )
    assert exc_info.value.code == "oof_sequence_bundle_read_failed"


# ---------------------------------------------------------------------------
# CR r2 Fixes: Real-Layout OOF + Full-Fit Intermediate Partitioning & Security
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "tamper_kind",
    ["manifests", "oos", "universal_pt", "oof_evidence", "fold_results"],
)
def test_cr2_oof_tampered_intermediate_file_sha_is_still_blocked(
    tmp_path: Path,
    tamper_kind: str,
) -> None:
    """CR r2: Tampering ANY local-only intermediate file after VM manifest generation MUST fail
    with `outbox_sha256_mismatch` (all outbox files remain SHA-verified)."""
    fx = _build_realistic_prep_and_seq_oof_fixture(
        tmp_path / f"tamper_{tamper_kind}",
        cohort_id=f"cohort-tamper-{tamper_kind}",
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        include_expected_rows_in_request=False,
        real_layout=True,
        include_downstream_and_intermediates=True,
    )
    prep_prefix = fx["oof_request"]["prep_gcs_prefix"]
    cohort = fx["cohort_id"]
    target_map = {
        "manifests": f"{prep_prefix}/manifests/{cohort}-w0-tree.json",
        "oos": f"{prep_prefix}/oos/{cohort}-w0/tree.npz",
        "universal_pt": f"universal/alstm/{cohort}-w0.pt",
        "oof_evidence": f"{prep_prefix}/oof/{cohort}/w0/patchtst.evidence.json",
        "fold_results": f"walk_forward/oof_cohorts/{cohort}/fold_results/w0.json",
    }
    target_rel = target_map[tamper_kind]
    assert target_rel in fx["local_only_intermediate_paths"]
    target_fp = fx["outbox_dir"] / target_rel
    target_fp.write_bytes(target_fp.read_bytes() + b"TAMPERED")

    exec_meta = ExecutionMetadata(
        lock_sha256="2" * 64,
        code_tar_sha256="3" * 64,
        shim_sha256="4" * 64,
        elapsed_s=10.0,
        cu_delta=1.0,
        producer_runtime=fx["runtime"],
        gpu_type="A100",
    )
    with pytest.raises(VerificationError) as exc_info:
        verify_oof_outbox(
            outbox_dir=fx["outbox_dir"],
            oof_request=fx["oof_request"],
            expected_request_sha256=fx["oof_request_sha256"],
            vm_sha256_manifest=fx["vm_manifest"],
            code_tar_commit_sha=fx["producer_sha"],
            execution_meta=exec_meta,
            expected_producer_source_sha=fx["producer_sha"],
            expected_producer_runtime=fx["runtime"],
            staged_inputs_dir=fx["staged_dir"],
            source_bucket=fx["bucket"],
            repo_root=REPO_ROOT,
        )
    assert exc_info.value.code == "outbox_sha256_mismatch"


@pytest.mark.parametrize(
    "case_name,rel_template,expected_code",
    [
        ("stray_in_cohort_dir", "walk_forward/oof_cohorts/{cohort}/stray_unknown.json", "outbox_unreferenced_file"),
        ("stray_in_oof_dir", "{prep}/oof/{cohort}/w0/rogue_unreferenced.json", "outbox_unreferenced_file"),
        ("forbidden_serving", "universal/serving/active.json", "outbox_path_outside_allowed_prefix"),
        ("unknown_universal_slug", "universal/rogue_model/v1.pt", "outbox_path_outside_allowed_prefix"),
        ("tree_under_universal", "universal/lightgbm/v1.txt", "outbox_path_outside_allowed_prefix"),
        ("prep_input_poison", "{prep}/prep/batch_0.npz", "outbox_path_outside_allowed_prefix"),
        ("seq_input_poison", "{seq}/prep/batch_0.npz", "outbox_path_outside_allowed_prefix"),
        ("other_seq_long_poison", "universal/sequence_long/runs/other/prep/batch_0.npz", "outbox_path_outside_allowed_prefix"),
    ],
)
def test_cr2_oof_unknown_and_prep_sequence_paths_still_blocked(
    tmp_path: Path,
    case_name: str,
    rel_template: str,
    expected_code: str,
) -> None:
    """CR r2: Unknown/out-of-scope files AND prep/sequence input poison files are NEVER treated
    as known intermediate files and MUST be rejected fail-closed."""
    fx = _build_realistic_prep_and_seq_oof_fixture(
        tmp_path / f"blk_{case_name}",
        cohort_id=f"cohort-blk-{case_name}",
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        include_expected_rows_in_request=False,
        real_layout=True,
        include_downstream_and_intermediates=True,
    )
    rel = rel_template.format(
        cohort=fx["cohort_id"],
        prep=fx["oof_request"]["prep_gcs_prefix"],
        seq=fx["oof_request"]["sequence_gcs_prefix"],
    )
    raw = b'{"rogue": true}' if rel.endswith(".json") else (
        make_valid_pt_bytes() if rel.endswith(".pt") else (
            make_valid_lgbm_txt_bytes("LightGBM", "v1") if rel.endswith(".txt") else _make_poison_prep_npz(case_name)
        )
    )
    fp = fx["outbox_dir"] / rel
    fp.parent.mkdir(parents=True, exist_ok=True)
    fp.write_bytes(raw)
    fx["vm_manifest"]["files"][rel] = {"sha256": sha256_bytes(raw), "producer_runtime": fx["runtime"]}

    exec_meta = ExecutionMetadata(
        lock_sha256="2" * 64,
        code_tar_sha256="3" * 64,
        shim_sha256="4" * 64,
        elapsed_s=10.0,
        cu_delta=1.0,
        producer_runtime=fx["runtime"],
        gpu_type="A100",
    )
    with pytest.raises(VerificationError) as exc_info:
        verify_oof_outbox(
            outbox_dir=fx["outbox_dir"],
            oof_request=fx["oof_request"],
            expected_request_sha256=fx["oof_request_sha256"],
            vm_sha256_manifest=fx["vm_manifest"],
            code_tar_commit_sha=fx["producer_sha"],
            execution_meta=exec_meta,
            expected_producer_source_sha=fx["producer_sha"],
            expected_producer_runtime=fx["runtime"],
            staged_inputs_dir=fx["staged_dir"],
            source_bucket=fx["bucket"],
            repo_root=REPO_ROOT,
        )
    assert exc_info.value.code == expected_code


def test_cr2_full_fit_real_layout_intermediates_publish_and_security_guards(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r2: Real-layout full_fit outbox containing runner intermediates (`manifests/`, `oos/`,
    `frozen_models/`, `ic_tracking.json`, `ic_history/`, `training_call_journal/`, `meta/`):
    - Passes `verify_full_fit_outbox`, `run_publish(upload=False/True)`, and `run_shadow_readback`.
    - 0 GCS writes for all intermediate files; all intermediate files SHA-verified & listed in receipt.
    - Tampered intermediate SHA -> `outbox_sha256_mismatch`.
    - Unknown stray files & prep/sequence poison files -> blocked fail-closed!
    """
    cohort = "shadow-rehearsal-20261231-ff"
    env = _make_base_env(tmp_path, target_is_shadow=True, monkeypatch=monkeypatch)
    cfg = env["config"]

    fx = build_full_fit_outbox_fixture(
        tmp_path / "ff_fx",
        cohort_id=cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
    )
    # Give full_fit_request a realistic nested canonical prep prefix + sequence prefix (as in prod).
    prep_prefix = "universal/canonical_adjusted_v6/test-ff-real"
    seq_prefix = "universal/sequence_long/runs/test-ff-real"
    ff_req = copy.deepcopy(fx["full_fit_request"])
    ff_req["gcs_prefix"] = prep_prefix
    ff_req["prep_gcs_prefix"] = prep_prefix
    ff_req["sequence_gcs_prefix"] = seq_prefix
    ff_req.pop("request_sha256", None)
    ff_req_sha = compute_request_sha256(ff_req)
    ff_req["request_sha256"] = ff_req_sha
    fx["full_fit_request"] = ff_req
    fx["full_fit_request_sha256"] = ff_req_sha

    # Plant real full_fit runner intermediate files inside outbox + vm_sha256_manifest.
    oos_buf = io.BytesIO()
    np.savez_compressed(oos_buf, group=np.asarray("tree", dtype=str), y_test=np.asarray([0.02], dtype=float))
    cand_ver = str(fx["terminal_payload"].get("candidate_version") or "v20261231")
    intermediates: dict[str, bytes] = {
        f"{prep_prefix}/manifests/{ff_req['run_id']}.json": json.dumps({"run_id": ff_req["run_id"]}).encode("utf-8"),
        f"{prep_prefix}/oos/{cand_ver}/tree.npz": oos_buf.getvalue(),
        f"{prep_prefix}/frozen_models/lightgbm/tmp.txt": make_valid_lgbm_txt_bytes("LightGBM", "tmp"),
        f"{prep_prefix}/ic_tracking.json": json.dumps({"LightGBM": {"oos_ic": 0.05}}).encode("utf-8"),
        f"{prep_prefix}/ic_history/2026-12.json": json.dumps({"month": "2026-12"}).encode("utf-8"),
        f"training_call_journal/{ff_req['run_id']}.json": json.dumps({"run_id": ff_req["run_id"]}).encode("utf-8"),
        "meta/rank_stacker.json": json.dumps({"status": "skipped"}).encode("utf-8"),
    }
    for rel, raw in intermediates.items():
        fp = fx["outbox_dir"] / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(raw)
        fx["vm_manifest"]["files"][rel] = {"sha256": sha256_bytes(raw), "producer_runtime": RUNTIME_A100}

    bucket = FakeGcsBucket()
    store = FakeGcsStore(bucket)
    req_path = f"walk_forward/oof_cohorts/{cohort}/full_fit/{fx['cutoff_date']}.{ff_req['run_id']}.request.json"
    bucket.put_json(req_path, ff_req)
    run_key = derive_run_key(cohort, "full_fit", ff_req_sha)

    rdir = run_dir_for(cfg.runs_root, run_key)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    write_or_verify_target_lock(
        rdir,
        target="shadow",
        cohort_id=cohort,
        run_key=run_key,
        request_kind="full_fit",
        request_sha256=ff_req_sha,
        request_path=req_path,
        now_utc=FIXED_NOW,
    )
    sdir = saved_inputs_dir(rdir)
    sdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    req_bytes = json.dumps(ff_req, sort_keys=True).encode("utf-8")
    atomic_write_bytes_0600(sdir / "request.json", req_bytes)
    atomic_write_json_0600(
        saved_inputs_manifest_path(rdir),
        {
            "schema_version": "r33-monthly-direct-saved-inputs-v1",
            "cohort_id": cohort,
            "run_key": run_key,
            "request_kind": "full_fit",
            "request_path": req_path,
            "request_sha256": ff_req_sha,
            "saved_request_file": "request.json",
            "saved_request_bytes_sha256": sha256_bytes_hex(req_bytes),
        },
    )
    atomic_write_json_0600(
        rdir / "run.json",
        {
            "run_key": run_key,
            "producer_source_sha": PRODUCER_SHA,
            "lock_sha256": cfg.lock_sha256,
            "code_tar_sha256": "c" * 64,
            "shim_sha256": cfg.shim_sha256,
            "elapsed_s": 1200.0,
            "cu_delta": 4.5,
        },
    )
    atomic_write_json_0600(rdir / "vm_sha256_manifest.json", fx["vm_manifest"])
    import shutil

    shutil.copytree(fx["outbox_dir"], rdir / "outbox")
    bucket.write_calls.clear()

    # 1. Dry-run -> 0 GCS writes
    dry = run_publish(
        cfg,
        run_key=run_key,
        upload=False,
        requested_target="shadow",
        gcs_store=store,
        bucket=bucket,
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW,
    )
    assert dry.ok and dry.dry_run
    assert bucket.write_calls == []

    # 2. Live shadow publish -> uploads ONLY release artifacts + receipt + terminal; 0 writes for intermediates!
    live = run_publish(
        cfg,
        run_key=run_key,
        upload=True,
        requested_target="shadow",
        gcs_store=store,
        bucket=bucket,
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW,
    )
    assert live.ok and not live.dry_run
    uploaded_rel = {p[len(f"shadow/{cohort}/"):] for p in live.publish_result.uploaded_targets}
    for rel, raw in intermediates.items():
        assert rel not in uploaded_rel, f"full_fit intermediate must NOT be uploaded: {rel}"
        assert f"shadow/{cohort}/{rel}" not in bucket.write_calls

    receipt_doc = json.loads(live.receipt_path.read_text(encoding="utf-8"))
    assert receipt_doc["local_only_intermediate_count"] == len(intermediates)
    rec_map = {e["path"]: e for e in receipt_doc["local_only_intermediate_files"]}
    assert set(rec_map) == set(intermediates)
    for rel, raw in intermediates.items():
        assert rec_map[rel]["sha256"] == sha256_bytes(raw)
        assert rec_map[rel]["bytes"] == len(raw)
        assert rel not in receipt_doc["file_sha256_map"]

    # 3. shadow-readback passes on full_fit shadow objects!
    rb = run_shadow_readback(
        shadow_prefix=f"shadow/{cohort}",
        cohort_id=cohort,
        kind="full_fit",
        repo_root=REPO_ROOT,
        bucket=bucket,
        full_fit_request=ff_req,
    )
    assert rb.ok, rb.to_dict()

    # 4. Security guards: tampered intermediate SHA, stray unknown files, and prep/sequence poison ALL blocked!
    exec_meta = ExecutionMetadata(
        lock_sha256="2" * 64,
        code_tar_sha256="3" * 64,
        shim_sha256="4" * 64,
        elapsed_s=10.0,
        cu_delta=1.0,
        producer_runtime=RUNTIME_A100,
        gpu_type="A100",
    )

    # 4a. Tampered intermediate SHA -> outbox_sha256_mismatch
    tamper_dir = tmp_path / "ff_tamper"
    shutil.copytree(fx["outbox_dir"], tamper_dir)
    first_int = next(iter(intermediates))
    (tamper_dir / first_int).write_bytes(b"TAMPERED")
    with pytest.raises(VerificationError) as exc_t:
        verify_full_fit_outbox(
            outbox_dir=tamper_dir,
            full_fit_request=ff_req,
            expected_request_sha256=ff_req_sha,
            vm_sha256_manifest=fx["vm_manifest"],
            execution_meta=exec_meta,
            code_tar_commit_sha=PRODUCER_SHA,
            expected_producer_runtime=RUNTIME_A100,
            expected_gpu_type="A100",
            repo_root=REPO_ROOT,
        )
    assert exc_t.value.code == "outbox_sha256_mismatch"

    # 4b. Unknown stray files & prep/sequence poison inputs -> blocked fail-closed!
    for label, bad_rel, bad_bytes, exp_code in (
        ("stray_full_fit", f"walk_forward/oof_cohorts/{cohort}/full_fit/stray.json", b"{}", "outbox_unreferenced_file"),
        ("stray_in_release_model_dir", "universal/lightgbm/rogue.json", b"{}", "outbox_unreferenced_file"),
        ("unselected_model", "universal/dlinear/v1.pt", make_valid_pt_bytes(), "outbox_path_outside_allowed_prefix"),
        ("forbidden_serving", "universal/serving/active.json", b"{}", "outbox_path_outside_allowed_prefix"),
        ("prep_poison", f"{prep_prefix}/prep/batch_0.npz", _make_poison_prep_npz("ff_prep"), "outbox_path_outside_allowed_prefix"),
        ("seq_poison", f"{seq_prefix}/prep/batch_0.npz", _make_poison_sequence_npz("ff_seq"), "outbox_path_outside_allowed_prefix"),
    ):
        case_dir = tmp_path / f"ff_blk_{label}"
        shutil.copytree(fx["outbox_dir"], case_dir)
        bp = case_dir / bad_rel
        bp.parent.mkdir(parents=True, exist_ok=True)
        bp.write_bytes(bad_bytes)
        bad_vm = copy.deepcopy(fx["vm_manifest"])
        bad_vm["files"][bad_rel] = {"sha256": sha256_bytes(bad_bytes), "producer_runtime": RUNTIME_A100}
        with pytest.raises(VerificationError) as exc_b:
            verify_full_fit_outbox(
                outbox_dir=case_dir,
                full_fit_request=ff_req,
                expected_request_sha256=ff_req_sha,
                vm_sha256_manifest=bad_vm,
                execution_meta=exec_meta,
                code_tar_commit_sha=PRODUCER_SHA,
                expected_producer_runtime=RUNTIME_A100,
                expected_gpu_type="A100",
                repo_root=REPO_ROOT,
            )
        assert exc_b.value.code == exp_code, f"{label}: got {exc_b.value.code}, expected {exp_code}"
