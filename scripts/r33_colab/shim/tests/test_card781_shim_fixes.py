"""Card #781 PR-1 regression & contract tests (Issues 1, 2, 4).

Covers:
1. Issue 1 (Two-layer bucket validation + VM fail-closed derivation):
   - Mac stager `verify_staged_manifests_single_source_bucket` recursive scan & zero-leak summary
   - VM `resolve_staged_prep_bucket` full-JSON scan (kills first-URI shortcut mutant), fail-closed on
     multi-bucket, corrupt JSON, non-object root, malformed `gs://` URI, sentinel fallback on missing/0-URI
   - Parent & child subprocess `GCS_BUCKET_NAME` + `storage.Client().bucket(...).name` binding
   - Zero bucket-name leakage across `execution_receipt.json`, exception messages, and CLI stderr/`job.err`
2. Issue 2 (Single-source-of-truth writable prefixes for non-tree `universal/<slug>/` + `timesfm`):
   - `default_writable_prefixes` allows `universal/{tabm,alstm,timexer,timesfm,...}/` under nested `prep_prefix`
   - Blocks `universal/serving/`, `universal/registry/`, `market_regime/`
   - Compatible with `scripts/r33_colab/runner/outbox_filter.py` forbidden lists
3. Issue 4 (Default 32 GiB RAM budget + `mem_map` override + per-child `peak_rss_mb` telemetry):
   - `DEFAULT_RAM_BUDGET_MB == 32 * 1024`
   - `mem_map` admission override, fail-closed validation, and `--mem-map-json` CLI passthrough
   - Real subprocess worker `peak_rss_mb` recorded in `execution_receipt.json["scheduler"]["task_peak_rss_mb"]`
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
import types
from pathlib import Path
from typing import Any

import pytest

from scripts.r33_colab.runner.outbox_filter import (
    FORBIDDEN_PROD_PREFIXES,
    classify_outbox_path,
)
from scripts.r33_colab.shim.bucket_guard import (
    resolve_staged_prep_bucket,
    verify_staged_manifests_single_source_bucket,
)
from scripts.r33_colab.shim.exceptions import SchedulerConfigError
from scripts.r33_colab.shim.gcs_shim.mirror import (
    DEFAULT_MIRROR_BUCKET_NAME,
    GcsShimConfig,
    LocalGcsStore,
)
from scripts.r33_colab.shim import _worker as shim_worker
from scripts.r33_colab.shim.run_job import (
    DEFAULT_MODEL_SLUGS,
    NON_TREE_UNIVERSAL_SLUGS,
    _is_forbidden_writable_prefix,
    default_writable_prefixes,
    derive_model_slugs_from_roster,
    main as run_job_main,
    run_shim_job,
)
from scripts.r33_colab.shim.runtime import ShimRuntime, ShimRuntimeConfig
from scripts.r33_colab.shim.scheduler import (
    DEFAULT_RAM_BUDGET_MB,
    FunctionResourceSpec,
    TaskScheduler,
    normalize_mem_map,
)
from scripts.r33_colab.shim.tests import _scheduler_workers

REPO_ROOT = Path(__file__).resolve().parents[4]
TEST_PRODUCER_SHA = "a" * 40
STUB_BUCKET = "stub-models-bucket-xyz"
STUB_OTHER_BUCKET = "stub-other-bucket-abc"


def _write_json(path: Path, payload: Any) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    return path


# ---------------------------------------------------------------------------
# Issue 1: Two-layer bucket validation & VM fail-closed derivation
# ---------------------------------------------------------------------------


def test_resolve_staged_prep_bucket_single_bucket_parent_child_and_zero_leak(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Single-bucket manifest sets parent & child bucket bindings and leaks 0 occurrences anywhere."""
    staged_dir = tmp_path / "staged"
    outbox_dir = tmp_path / "outbox"
    receipt_path = tmp_path / "work" / "execution_receipt.json"
    prep_prefix = "universal/canonical_adjusted_v6/2026-12-19"

    _write_json(
        staged_dir / prep_prefix / "prep" / "manifest.json",
        {
            "schema_version": "active8-canonical-adjusted-prep-v3",
            "global_capture": {
                "us_component": {
                    "gcs_uri": f"gs://{STUB_BUCKET}/global/us_daily.parquet",
                },
                "extra_sources": [
                    {"gcs_uri": f"gs://{STUB_BUCKET}/global/twse_calendar.json"},
                    {"nested": [f"gs://{STUB_BUCKET}/universal/prep/batch_0.npz"]},
                ],
            },
        },
    )

    bucket_name, bucket_source = resolve_staged_prep_bucket(staged_dir, prep_prefix)
    assert bucket_name == STUB_BUCKET
    assert bucket_source == "staged_manifest"

    observed: dict[str, Any] = {}

    class _FakeWalkForward:
        @staticmethod
        def local(payload: dict[str, Any]) -> dict[str, Any]:
            import modal
            from google.cloud import storage

            observed["parent_env_bucket"] = os.environ.get("GCS_BUCKET_NAME")
            observed["parent_explicit_bucket_name"] = storage.Client().bucket(
                os.environ["GCS_BUCKET_NAME"]
            ).name
            observed["parent_default_bucket_name"] = storage.Client().bucket("").name

            app = modal.App("card781-bucket-check")
            child_fn = app.function(cpu=1, memory=1024, timeout=30)(
                _scheduler_workers.report_bucket_and_allocate_rss
            )
            observed["child"] = child_fn.remote(2)
            return {"status": "ok"}

    fake_modal_app = types.ModuleType("modal_app")
    fake_modal_app.walk_forward_orchestrator = _FakeWalkForward  # type: ignore[attr-defined]

    real_import_module = __import__("importlib").import_module

    def _patched_import(name: str, package: str | None = None):
        if name == "modal_app":
            return fake_modal_app
        return real_import_module(name, package)

    monkeypatch.setattr("scripts.r33_colab.shim.run_job.importlib.import_module", _patched_import)

    summary = run_shim_job(
        run_mode="oof",
        producer_sha=TEST_PRODUCER_SHA,
        staged_dir=staged_dir,
        outbox_dir=outbox_dir,
        request_payload={"prep_gcs_prefix": prep_prefix, "windows": [{"window_id": 0}]},
        repo_root=REPO_ROOT,
        cohort_id="c-781-bucket",
        run_key="rk-781-bucket",
        receipt_output=receipt_path,
        execution_mode="process",
        mem_map={"report_bucket_and_allocate_rss": 2048},
    )

    # Parent & child subprocess bindings match derived bucket name.
    assert observed["parent_env_bucket"] == STUB_BUCKET
    assert observed["parent_explicit_bucket_name"] == STUB_BUCKET
    assert observed["parent_default_bucket_name"] == STUB_BUCKET
    assert observed["child"]["pid"] != os.getpid()
    assert observed["child"]["env_bucket"] == STUB_BUCKET
    assert observed["child"]["explicit_bucket_name"] == STUB_BUCKET
    assert observed["child"]["default_bucket_name"] == STUB_BUCKET

    # Receipt records bucket_source="staged_manifest", scheduler telemetry, and ZERO bucket name.
    receipt_text = receipt_path.read_text(encoding="utf-8")
    assert STUB_BUCKET not in receipt_text
    receipt = json.loads(receipt_text)
    assert receipt["bucket_source"] == "staged_manifest"
    assert summary["execution_receipt"]["bucket_source"] == "staged_manifest"
    assert receipt["scheduler"]["ram_budget_mb_total"] == DEFAULT_RAM_BUDGET_MB == 32 * 1024
    assert receipt["scheduler"]["mem_map_applied"] == {"report_bucket_and_allocate_rss": 2048}
    rss_entry = receipt["scheduler"]["task_peak_rss_mb"]["report_bucket_and_allocate_rss"]
    assert rss_entry["count"] == 1
    assert 1.0 < rss_entry["max_peak_rss_mb"] < 65536.0
    assert rss_entry["last_peak_rss_mb"] == rss_entry["max_peak_rss_mb"]
    assert rss_entry["max_self_peak_rss_mb"] > 1.0
    assert rss_entry["max_children_peak_rss_mb"] >= 0.0

    # Real-time task_peak_rss.jsonl is written alongside execution_receipt.json.
    rss_jsonl_path = receipt_path.parent / "task_peak_rss.jsonl"
    assert rss_jsonl_path.is_file()
    rss_lines = [json.loads(line) for line in rss_jsonl_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(rss_lines) == 1
    assert rss_lines[0]["fn"] == "report_bucket_and_allocate_rss"
    assert rss_lines[0]["peak_rss_mb"] == rss_entry["max_peak_rss_mb"]
    assert STUB_BUCKET not in rss_jsonl_path.read_text(encoding="utf-8")


def test_resolve_staged_prep_bucket_multi_bucket_fails_closed_and_zero_leak_stderr(
    tmp_path: Path,
) -> None:
    """Two distinct buckets MUST raise even when first URI (us_component) is valid; zero leak in stderr/job.err."""
    staged_dir = tmp_path / "staged"
    outbox_dir = tmp_path / "outbox"
    prep_prefix = "universal"

    _write_json(
        staged_dir / prep_prefix / "prep" / "manifest.json",
        {
            "global_capture": {
                "us_component": {
                    "gcs_uri": f"gs://{STUB_BUCKET}/global/us.parquet",
                },
            },
            "secondary_artifact": {
                "gcs_uri": f"gs://{STUB_OTHER_BUCKET}/other/file.parquet",
            },
        },
    )

    with pytest.raises(ValueError, match="^staged_manifest_multiple_buckets_disallowed$") as exc_info:
        resolve_staged_prep_bucket(staged_dir, prep_prefix)
    err_msg = str(exc_info.value)
    assert STUB_BUCKET not in err_msg
    assert STUB_OTHER_BUCKET not in err_msg

    # Verify CLI subprocess failure stderr (job.err) also leaks 0 occurrences of either bucket name.
    req_path = _write_json(
        staged_dir / "oof_request.json",
        {"prep_gcs_prefix": prep_prefix, "windows": [{"window_id": 0}]},
    )
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "scripts.r33_colab.shim.run_job",
            "--run-mode",
            "oof",
            "--producer-sha",
            TEST_PRODUCER_SHA,
            "--staged-dir",
            str(staged_dir),
            "--outbox-dir",
            str(outbox_dir),
            "--cohort-id",
            "c-781-multi",
            "--repo-root",
            str(REPO_ROOT),
            "--request-path",
            str(req_path),
            "--no-check-vm-credential-paths",
        ],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
    )
    assert proc.returncode != 0
    combined = proc.stdout + "\n" + proc.stderr
    assert "staged_manifest_multiple_buckets_disallowed" in combined
    assert STUB_BUCKET not in combined
    assert STUB_OTHER_BUCKET not in combined


@pytest.mark.parametrize(
    ("label", "raw_content", "expected_code"),
    [
        (
            "corrupt_json_with_bucket",
            f'{{"us_component": {{"gcs_uri": "gs://{STUB_BUCKET}/a.parquet"',
            "invalid_staged_prep_manifest:json_decode_error",
        ),
        (
            "non_object_root_list",
            json.dumps([f"gs://{STUB_BUCKET}/a.parquet"]),
            "invalid_staged_prep_manifest:root_not_object",
        ),
        (
            "malformed_empty_bucket_after_valid_first_uri",
            json.dumps({
                "first": f"gs://{STUB_BUCKET}/ok.parquet",
                "second": "gs:///no-bucket",
            }),
            "invalid_staged_prep_manifest:malformed_gs_uri",
        ),
        (
            "malformed_bare_scheme",
            json.dumps({"uri": "gs://"}),
            "invalid_staged_prep_manifest:malformed_gs_uri",
        ),
        (
            "malformed_whitespace_in_uri",
            json.dumps({"uri": f"gs://{STUB_BUCKET} evil/x.parquet"}),
            "invalid_staged_prep_manifest:malformed_gs_uri",
        ),
    ],
)
def test_resolve_staged_prep_bucket_corrupt_or_malformed_fails_closed_no_fallback(
    tmp_path: Path,
    label: str,
    raw_content: str,
    expected_code: str,
) -> None:
    """Corrupt JSON, non-object root, or malformed `gs://` MUST fail closed (never silently fall back)."""
    staged_dir = tmp_path / label
    manifest_path = staged_dir / "universal" / "prep" / "manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(raw_content, encoding="utf-8")

    with pytest.raises(ValueError, match=f"^{expected_code}$") as exc_info:
        resolve_staged_prep_bucket(staged_dir, "universal")
    assert STUB_BUCKET not in str(exc_info.value)


def test_resolve_staged_prep_bucket_missing_or_zero_uri_returns_sentinel(tmp_path: Path) -> None:
    # 1. Missing manifest -> sentinel
    assert resolve_staged_prep_bucket(tmp_path / "empty_staged", "universal") == (
        DEFAULT_MIRROR_BUCKET_NAME,
        "sentinel",
    )

    # 2. Valid JSON object with 0 gs:// URIs -> sentinel
    staged_dir = tmp_path / "zero_uri"
    _write_json(
        staged_dir / "universal" / "prep" / "manifest.json",
        {"schema_version": "active8-canonical-adjusted-prep-v3", "output_rows": 100},
    )
    assert resolve_staged_prep_bucket(staged_dir, "universal") == (
        DEFAULT_MIRROR_BUCKET_NAME,
        "sentinel",
    )


def test_mac_stager_verify_staged_manifests_single_source_bucket(tmp_path: Path) -> None:
    """Mac-side stager verifies every `gs://` URI across manifests, emits zero-leak receipt, and fails closed."""
    staged_dir = tmp_path / "staged"
    _write_json(
        staged_dir / "universal" / "prep" / "manifest.json",
        {
            "global_capture": {
                "us_component": {"gcs_uri": f"gs://{STUB_BUCKET}/global/us.parquet"},
                "extra": [f"gs://{STUB_BUCKET}/global/a.json"],
            }
        },
    )
    _write_json(
        staged_dir / "universal" / "sequence_long" / "latest" / "prep" / "sequence_manifest.json",
        {"source_uri": f"gs://{STUB_BUCKET}/universal/sequence/batch_0.npz"},
    )

    summary = verify_staged_manifests_single_source_bucket(staged_dir, STUB_BUCKET)
    assert summary == {"manifest_count": 2, "gs_uri_count": 3, "single_source_bucket": True}
    assert STUB_BUCKET not in json.dumps(summary)

    # Explicit manifest_rel_paths subset + required_manifest_rel_path
    subset_summary = verify_staged_manifests_single_source_bucket(
        staged_dir,
        STUB_BUCKET,
        manifest_rel_paths=("universal/prep/manifest.json",),
        required_manifest_rel_path="universal/prep/manifest.json",
    )
    assert subset_summary == {"manifest_count": 1, "gs_uri_count": 2, "single_source_bucket": True}
    assert STUB_BUCKET not in json.dumps(subset_summary)

    # Mixed bucket in second manifest MUST raise without leaking either bucket name
    _write_json(
        staged_dir / "universal" / "sequence_long" / "latest" / "prep" / "sequence_manifest.json",
        {
            "first_uri": f"gs://{STUB_BUCKET}/ok.npz",
            "second_uri": f"gs://{STUB_OTHER_BUCKET}/rogue.npz",
        },
    )
    with pytest.raises(ValueError, match="^staged_manifest_bucket_mismatch$") as exc_info:
        verify_staged_manifests_single_source_bucket(staged_dir, STUB_BUCKET)
    assert STUB_BUCKET not in str(exc_info.value)
    assert STUB_OTHER_BUCKET not in str(exc_info.value)

    # Malformed URI in manifest MUST raise without leaking bucket name
    _write_json(
        staged_dir / "universal" / "sequence_long" / "latest" / "prep" / "sequence_manifest.json",
        {"bad_uri": "gs:///missing-bucket"},
    )
    with pytest.raises(ValueError, match="^invalid_staged_manifest:malformed_gs_uri$"):
        verify_staged_manifests_single_source_bucket(staged_dir, STUB_BUCKET)

    # Corrupt JSON MUST raise without leaking bucket name
    (staged_dir / "universal" / "sequence_long" / "latest" / "prep" / "sequence_manifest.json").write_text(
        f'{{"broken": "gs://{STUB_BUCKET}/x"',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="^invalid_staged_manifest:json_decode_error$") as exc_corrupt:
        verify_staged_manifests_single_source_bucket(staged_dir, STUB_BUCKET)
    assert STUB_BUCKET not in str(exc_corrupt.value)

    # Invalid expected_bucket / missing explicit manifest / path traversal fail closed
    with pytest.raises(ValueError, match="^invalid_expected_bucket$"):
        verify_staged_manifests_single_source_bucket(staged_dir, "")
    with pytest.raises(FileNotFoundError, match="^staged_manifest_missing$"):
        verify_staged_manifests_single_source_bucket(
            staged_dir, STUB_BUCKET, manifest_rel_paths=("universal/prep/does_not_exist.json",)
        )
    with pytest.raises(ValueError):
        verify_staged_manifests_single_source_bucket(
            staged_dir, STUB_BUCKET, manifest_rel_paths=("../escape.json",)
        )


def test_mac_stager_fails_closed_when_zero_manifests_or_required_manifest_missing(tmp_path: Path) -> None:
    """Should-1: Layer-1 MUST raise `staged_manifests_missing` when 0 manifests or required manifest missing."""
    empty_dir = tmp_path / "empty_staged"
    empty_dir.mkdir(parents=True, exist_ok=True)
    with pytest.raises(ValueError, match="^staged_manifests_missing$"):
        verify_staged_manifests_single_source_bucket(empty_dir, STUB_BUCKET)

    # Non-manifest JSON alone still yields manifest_count == 0 -> fail closed.
    _write_json(empty_dir / "universal" / "prep" / "other.json", {"ok": True})
    with pytest.raises(ValueError, match="^staged_manifests_missing$"):
        verify_staged_manifests_single_source_bucket(empty_dir, STUB_BUCKET)

    # Empty explicit manifest_rel_paths -> fail closed.
    with pytest.raises(ValueError, match="^staged_manifests_missing$"):
        verify_staged_manifests_single_source_bucket(empty_dir, STUB_BUCKET, manifest_rel_paths=())

    # Secondary manifest exists, but required `<prep_prefix>/prep/manifest.json` is missing -> fail closed.
    partial_dir = tmp_path / "partial_staged"
    _write_json(
        partial_dir / "universal" / "sequence" / "sequence_manifest.json",
        {"uri": f"gs://{STUB_BUCKET}/universal/sequence/batch_0.npz"},
    )
    with pytest.raises(ValueError, match="^staged_manifests_missing$"):
        verify_staged_manifests_single_source_bucket(
            partial_dir,
            STUB_BUCKET,
            required_manifest_rel_path="universal/prep/manifest.json",
        )
    with pytest.raises(ValueError, match="^staged_manifests_missing$"):
        verify_staged_manifests_single_source_bucket(
            partial_dir,
            STUB_BUCKET,
            manifest_rel_paths=("universal/sequence/sequence_manifest.json",),
            required_manifest_rel_path="universal/prep/manifest.json",
        )


def test_run_job_module_cli_help_emits_zero_runtime_warning() -> None:
    """Should-2: `python -m scripts.r33_colab.shim.run_job --help` emits 0 RuntimeWarning on stderr."""
    proc = subprocess.run(
        [sys.executable, "-W", "error::RuntimeWarning", "-m", "scripts.r33_colab.shim.run_job", "--help"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "RuntimeWarning" not in proc.stderr
    assert "found in sys.modules" not in proc.stderr


# ---------------------------------------------------------------------------
# Issue 2: Non-tree `universal/<slug>/` + `timesfm` writable prefixes
# ---------------------------------------------------------------------------


def test_default_writable_prefixes_non_tree_universal_slugs_timesfm_and_forbidden_guards(
    tmp_path: Path,
) -> None:
    """Nested prep_prefix allows universal/{tabm,alstm,timexer,timesfm}/ while blocking serving/registry."""
    prep_prefix = "universal/canonical_adjusted_v6/2026-12-19"
    prefixes = default_writable_prefixes(
        run_mode="oof",
        cohort_id="cohort-781",
        prep_prefix=prep_prefix,
        window_ids=(0, 1),
    )

    assert "timesfm" in DEFAULT_MODEL_SLUGS
    derived_default_slugs, derived_non_tree_slugs = derive_model_slugs_from_roster()
    assert DEFAULT_MODEL_SLUGS == derived_default_slugs
    assert NON_TREE_UNIVERSAL_SLUGS == derived_non_tree_slugs
    assert {
        "alstm",
        "dlinear",
        "gnn",
        "itransformer",
        "patchtst",
        "tabm",
        "tabm_mkt9",
        "timexer",
        "timesfm",
    }.issubset(set(NON_TREE_UNIVERSAL_SLUGS))
    assert set(NON_TREE_UNIVERSAL_SLUGS).issubset(set(DEFAULT_MODEL_SLUGS))

    for slug in NON_TREE_UNIVERSAL_SLUGS:
        assert f"universal/{slug}/" in prefixes
        assert f"{prep_prefix}/{slug}/" in prefixes

    # Should-3: Tree models remain restricted to `<prep_prefix>/<slug>/` (NOT `universal/<slug>/`).
    tree_slugs = (
        "lightgbm",
        "extratrees",
        "xgboost",
        "lightgbm_mkt0",
        "extratrees_mkt0",
        "extratrees_mkt9",
        "extratrees_mkt16",
        "extratrees_mkt18",
        "lightgbm_noetf",
    )
    for tree_slug in tree_slugs:
        assert f"{prep_prefix}/{tree_slug}/" in prefixes
        assert f"universal/{tree_slug}/" not in prefixes

    # Forbidden production prefixes MUST NEVER appear in writable prefixes.
    for forbidden in FORBIDDEN_PROD_PREFIXES:
        assert forbidden not in prefixes
        assert not any(p.startswith(forbidden) for p in prefixes)

    # Verify real LocalGcsStore write enforcement.
    store = LocalGcsStore(
        GcsShimConfig(
            staged_dir=tmp_path / "staged",
            outbox_dir=tmp_path / "outbox",
            writable_prefixes=prefixes,
        )
    )
    allowed_paths = (
        "universal/tabm/v1.pt",
        "universal/tabm_mkt9/metadata_cohort-781-w0.json",
        "universal/alstm/metadata_cohort-781-w0.json",
        "universal/timexer/v1.safetensors",
        "universal/timesfm/metadata_v1.json",
        f"{prep_prefix}/lightgbm/metadata_cohort-781-w0.json",
    )
    for rel in allowed_paths:
        store.write_bytes(rel, b"ok")
        # Compatible with C3 runner outbox_filter (none of these are excluded as forbidden prod paths).
        included, reason = classify_outbox_path(rel)
        assert included is True and reason is None

    # Tree model writing to `universal/lightgbm/...` under nested prep MUST be blocked.
    for blocked_tree_path in (
        "universal/lightgbm/v1.txt",
        "universal/extratrees/v1.joblib",
        "universal/xgboost/v1.json",
    ):
        with pytest.raises(PermissionError, match="gcs_write_outside_writable_prefixes"):
            store.write_bytes(blocked_tree_path, b"blocked")

    for forbidden_path in (
        "universal/serving/active.json",
        "universal/registry/model_registry.json",
        "market_regime/versions/v1/hmm.json",
    ):
        with pytest.raises(PermissionError, match="gcs_write_outside_writable_prefixes"):
            store.write_bytes(forbidden_path, b"blocked")

    # Fail closed if caller tries to inject forbidden model slugs or forbidden prep_prefix.
    with pytest.raises(ValueError, match="forbidden_model_slug"):
        default_writable_prefixes(run_mode="oof", cohort_id="c1", model_slugs=("serving",))
    with pytest.raises(ValueError, match="forbidden_model_slug"):
        default_writable_prefixes(run_mode="oof", cohort_id="c1", model_slugs=("registry",))
    with pytest.raises(ValueError, match="forbidden_prep_prefix"):
        default_writable_prefixes(run_mode="oof", cohort_id="c1", prep_prefix="universal/serving")

    # Nit-1: normalized `_is_forbidden_writable_prefix` catches traversal via `cohort_id` & direct calls.
    assert _is_forbidden_writable_prefix("universal/serving/") is True
    assert _is_forbidden_writable_prefix("walk_forward/oof_cohorts/../../universal/serving/") is True
    assert _is_forbidden_writable_prefix("../../../etc/") is True
    assert _is_forbidden_writable_prefix("") is True
    assert _is_forbidden_writable_prefix("universal/tabm/") is False
    with pytest.raises(ValueError, match="forbidden_writable_prefix"):
        default_writable_prefixes(
            run_mode="oof",
            cohort_id="../../universal/serving",
            prep_prefix=prep_prefix,
        )


# ---------------------------------------------------------------------------
# Issue 4: Default 32 GiB RAM budget + mem_map + per-child peak_rss_mb
# ---------------------------------------------------------------------------


def test_default_ram_budget_is_32gib_and_mem_map_controls_admission() -> None:
    """DEFAULT_RAM_BUDGET_MB == 32 GiB; mem_map overrides static Modal memory= for admission."""
    assert DEFAULT_RAM_BUDGET_MB == 32 * 1024

    default_sched = TaskScheduler(execution_mode="thread")
    try:
        assert default_sched.ram_budget_mb_total == 32 * 1024
    finally:
        default_sched.shutdown()

    # 1. Without mem_map, two 24 GiB tasks cannot co-run under 32 GiB budget (peak == 1).
    #    With mem_map overriding to 12 GiB each, both co-run (peak == 2, peak_ram == 24 GiB).
    def _run_pair(mem_map: dict[str, int] | None) -> tuple[int, int]:
        sched = TaskScheduler(
            gpu_tokens=2,
            ram_budget_mb=DEFAULT_RAM_BUDGET_MB,
            max_workers=4,
            mem_map=mem_map,
            execution_mode="thread",
        )
        lock = threading.Lock()
        active = 0
        peak = 0

        def _work(idx: int) -> int:
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            try:
                time.sleep(0.15)
                return idx
            finally:
                with lock:
                    active -= 1

        try:
            spec = FunctionResourceSpec(name="heavy_train_fn", cpu=1, memory_mb=24 * 1024, timeout_s=10)
            handles = [sched.submit(_work, spec, args=(i,)) for i in range(2)]
            assert [h.get() for h in handles] == [0, 1]
            return peak, sched.peak_ram_in_use_mb
        finally:
            sched.shutdown()

    peak_no_override, ram_no_override = _run_pair(None)
    assert peak_no_override == 1
    assert ram_no_override == 24 * 1024

    peak_with_override, ram_with_override = _run_pair({"heavy_train_fn": 12 * 1024})
    assert peak_with_override == 2
    assert ram_with_override == 24 * 1024

    # 2. mem_map > ram_budget_mb clamps & serializes cleanly when clamp_oversized_memory=True,
    #    and raises SchedulerConfigError when clamp_oversized_memory=False.
    sched_clamp = TaskScheduler(
        ram_budget_mb=4096,
        mem_map={"oversized_fn": 8192},
        clamp_oversized_memory=True,
        execution_mode="thread",
    )
    try:
        spec = FunctionResourceSpec(name="oversized_fn", cpu=1, memory_mb=512, timeout_s=10)
        assert sched_clamp.submit(lambda x: x + 1, spec, args=(41,)).get() == 42
        assert sched_clamp.peak_ram_in_use_mb == 4096
    finally:
        sched_clamp.shutdown()

    sched_strict = TaskScheduler(
        ram_budget_mb=4096,
        mem_map={"oversized_fn": 8192},
        clamp_oversized_memory=False,
        execution_mode="thread",
    )
    try:
        spec = FunctionResourceSpec(name="oversized_fn", cpu=1, memory_mb=512, timeout_s=10)
        with pytest.raises(SchedulerConfigError, match="task_memory_exceeds_ram_budget"):
            sched_strict.submit(lambda x: x, spec, args=(1,))
    finally:
        sched_strict.shutdown()


@pytest.mark.parametrize(
    "bad_mem_map",
    [
        {"fn": 0},
        {"fn": -512},
        {"fn": 1024.5},
        {"fn": float("nan")},
        {"fn": float("inf")},
        {"fn": True},
        {"fn": "4096"},
        {"": 1024},
        "not-a-mapping",
    ],
)
def test_mem_map_invalid_values_fail_closed(bad_mem_map: Any) -> None:
    with pytest.raises(SchedulerConfigError):
        normalize_mem_map(bad_mem_map)
    with pytest.raises(SchedulerConfigError):
        TaskScheduler(mem_map=bad_mem_map, execution_mode="thread")


def test_run_job_cli_mem_map_json_passthrough_and_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    req_file = _write_json(tmp_path / "req.json", {})
    captured: list[dict[str, int]] = []

    def _fake_run_shim_job(**kwargs: Any) -> dict[str, Any]:
        captured.append(dict(kwargs["mem_map"]))
        return {
            "orchestrator_result": {},
            "execution_receipt": {"shim_tree_sha256": "0" * 64, "outbox_file_count": 0},
        }

    monkeypatch.setattr("scripts.r33_colab.shim.run_job.run_shim_job", _fake_run_shim_job)

    base_argv = [
        "--run-mode",
        "oof",
        "--producer-sha",
        TEST_PRODUCER_SHA,
        "--staged-dir",
        str(tmp_path / "staged"),
        "--outbox-dir",
        str(tmp_path / "outbox"),
        "--cohort-id",
        "c-781-cli",
        "--request-path",
        str(req_file),
        "--no-check-vm-credential-paths",
    ]
    assert run_job_main([*base_argv, "--mem-map-json", '{"train_wf_alstm_window": 16384}']) == 0
    assert captured == [{"train_wf_alstm_window": 16384}]

    for bad_arg in ("not-json", "[1, 2]", '{"fn": 0}', '{"fn": -10}', '{"fn": true}'):
        with pytest.raises(SchedulerConfigError):
            run_job_main([*base_argv, "--mem-map-json", bad_arg])


def test_subprocess_peak_rss_mb_recorded_across_multiple_calls_in_receipt(tmp_path: Path) -> None:
    """Execution receipt captures count, max_peak_rss_mb, and last_peak_rss_mb per subprocess function."""
    receipt_path = tmp_path / "work" / "execution_receipt.json"
    cfg = ShimRuntimeConfig(
        producer_sha=TEST_PRODUCER_SHA,
        staged_dir=tmp_path / "staged",
        outbox_dir=tmp_path / "outbox",
        execution_mode="process",
        mem_map={"report_bucket_and_allocate_rss": 4096},
    )

    with ShimRuntime(cfg) as rt:
        import modal

        app = modal.App("rss-telemetry-test")
        fn = app.function(cpu=1, memory=24576, timeout=30)(
            _scheduler_workers.report_bucket_and_allocate_rss
        )
        r1 = fn.remote(2)
        r2 = fn.remote(6)
        assert r1["pid"] != os.getpid()
        assert r2["pid"] != os.getpid()
        receipt = rt.write_execution_receipt(receipt_path, run_mode="oof", cohort_id="c-rss")

    loaded = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert loaded == receipt
    assert loaded["bucket_source"] == "sentinel"
    sched_info = loaded["scheduler"]
    assert sched_info["ram_budget_mb_total"] == DEFAULT_RAM_BUDGET_MB == 32 * 1024
    assert sched_info["mem_map_applied"] == {"report_bucket_and_allocate_rss": 4096}
    # Peak RAM uses mem_map=4096 per call (never the declared 24576 MiB).
    assert sched_info["peak_ram_in_use_mb"] in (4096, 8192)
    assert sched_info["peak_ram_in_use_mb"] < 24576
    entry = sched_info["task_peak_rss_mb"]["report_bucket_and_allocate_rss"]
    assert entry["count"] == 2
    assert entry["max_peak_rss_mb"] > 1.0
    assert entry["last_peak_rss_mb"] > 1.0
    assert entry["max_peak_rss_mb"] >= entry["last_peak_rss_mb"]
    assert entry["max_self_peak_rss_mb"] > 1.0
    assert entry["max_children_peak_rss_mb"] >= 0.0


def test_worker_peak_rss_includes_rusage_children_and_flushes_jsonl_per_task(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Should-4: `peak_rss_mb = max(self, children)` and each task appends immediately to `task_peak_rss.jsonl`."""
    import resource

    # 1. Unit proof: when RUSAGE_CHILDREN > RUSAGE_SELF, peak_rss_mb reflects the child peak.
    scale = 1024 * 1024 if sys.platform == "darwin" else 1024

    def _fake_getrusage(who: int) -> Any:
        if who == resource.RUSAGE_SELF:
            return types.SimpleNamespace(ru_maxrss=100 * scale)
        if who == resource.RUSAGE_CHILDREN:
            return types.SimpleNamespace(ru_maxrss=256 * scale)
        raise AssertionError(f"unexpected who={who}")

    monkeypatch.setattr(shim_worker.resource, "getrusage", _fake_getrusage)
    metrics = shim_worker._current_process_peak_rss_metrics()
    assert metrics == {
        "peak_rss_mb": 256.0,
        "self_peak_rss_mb": 100.0,
        "children_peak_rss_mb": 256.0,
    }
    monkeypatch.undo()

    # 2. Real subprocess + real-time JSONL flush per completed task BEFORE receipt is written.
    rss_log = tmp_path / "work" / "task_peak_rss.jsonl"
    cfg = ShimRuntimeConfig(
        producer_sha=TEST_PRODUCER_SHA,
        staged_dir=tmp_path / "staged",
        outbox_dir=tmp_path / "outbox",
        execution_mode="process",
        rss_log_path=rss_log,
    )
    with ShimRuntime(cfg) as rt:
        import modal

        app = modal.App("rss-children-jsonl-test")
        fn = app.function(cpu=1, memory=2048, timeout=30)(
            _scheduler_workers.spawn_child_allocating_rss
        )
        res1 = fn.remote(8)
        assert res1["pid"] != os.getpid()
        assert res1["child_alloc_bytes"] == 8 * 1024 * 1024

        # Immediately after task 1 (before task 2 or write_execution_receipt), JSONL already has 1 line!
        assert rss_log.is_file()
        lines_after_1 = [json.loads(line) for line in rss_log.read_text(encoding="utf-8").splitlines() if line.strip()]
        assert len(lines_after_1) == 1
        rec1 = lines_after_1[0]
        assert rec1["fn"] == "spawn_child_allocating_rss"
        assert isinstance(rec1["ts"], str) and rec1["ts"]
        assert rec1["self_peak_rss_mb"] > 1.0
        assert rec1["children_peak_rss_mb"] > 1.0
        assert rec1["peak_rss_mb"] == round(max(rec1["self_peak_rss_mb"], rec1["children_peak_rss_mb"]), 2)

        res2 = fn.remote(12)
        assert res2["child_alloc_bytes"] == 12 * 1024 * 1024
        lines_after_2 = [json.loads(line) for line in rss_log.read_text(encoding="utf-8").splitlines() if line.strip()]
        assert len(lines_after_2) == 2
        assert lines_after_2[1]["fn"] == "spawn_child_allocating_rss"
        assert lines_after_2[1]["children_peak_rss_mb"] > 1.0

        summary = rt.scheduler.task_peak_rss_summary()  # type: ignore[union-attr]
        assert summary["spawn_child_allocating_rss"]["count"] == 2
        assert summary["spawn_child_allocating_rss"]["max_children_peak_rss_mb"] > 1.0
