"""Gate G-C3 checker: controller external full-fit branch with FakeD1Client, 0 webhooks, 0 Modal calls.

Implements SPEC §5.3 G-C3 (board#888) and CR r1 fix S3:
- Reuses `FakeD1Client` and `FakeBucket` directly from `ml-controller/tests/test_external_producer_c4.py`.
- Invokes the real controller `dispatch_oof_full_fit_training(..., full_fit_producer="colab", allow_new_dispatch=False)`
  and real `_repair_completed_oof_registry_owner` against `FakeD1Client` and `FakeBucket`.
- Poison-pills `services.modal_client` and outbound HTTP clients (`httpx`, `urllib.request`) to prove:
  * `webhooks_sent == 0`
  * `modal_calls == 0`
- Verifies:
  * Pre-terminal poll returns `status == "pending"`, `external_compute_pending is True`
  * Post-terminal poll returns `status == "completed"`, `retry_required is False`
  * `release_registry` equals verifier expectation (`expected_release_registry.json`)
  * `candidate_registry_complete(release_registry, release_models) is True`
  * `artifacts_missing_pit_binding(...) == []`
  * Updated receipt carries `terminal_payload_path` & `terminal_payload_checksum` and NO `function_call_id`
- S3: Explicitly discloses in `details["unverified_components"]`, `details["stub_disclosure"]`, and
  `inferred_notes` that `build_oof_full_fit_dispatch_plan` and `full_fit_input_identity` are stubbed
  in this offline harness and therefore NOT verified here.
"""
from __future__ import annotations

import argparse
import asyncio
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import re
import sys
import types
from typing import Any, Iterator, Sequence
import urllib.request

from scripts.r33_colab.verify_publish.common import ensure_controller_on_sys_path

from .common import (
    EVIDENCE_VERIFIED,
    GateRow,
    build_gate_report,
    hydrate_fake_bucket_from_dir,
    load_c4_fakes,
    load_json_strict,
    parse_candidate_list,
    write_gate_report,
)

_INSERT_ARTIFACT_COLS_RE = re.compile(
    r"insert\s+into\s+model_artifact_registry\s*\(([^)]+)\)",
    re.IGNORECASE | re.DOTALL,
)

GC3_UNVERIFIED_STUBS: tuple[str, ...] = (
    "build_oof_full_fit_dispatch_plan",
    "full_fit_input_identity",
)
GC3_STUB_DISCLOSURE = (
    "G-C3 離線檢查以固定函式替代 dispatch plan (build_oof_full_fit_dispatch_plan) 與 "
    "input_identity (full_fit_input_identity)，這兩項沒有驗到。"
)


def _make_column_aware_fake_d1(base_fake_d1_cls: type) -> Any:
    """Subclass C4 FakeD1Client so real `upsert_artifact_records` column lists map cleanly by name."""

    class _ColumnAwareFakeD1(base_fake_d1_cls):  # type: ignore[misc,valid-type]
        def execute(self, sql: str, params: list[Any] | None = None, *args: Any, **kwargs: Any):
            params_list = list(params or [])
            match = _INSERT_ARTIFACT_COLS_RE.search(sql)
            if match:
                self.executed.append((sql, params_list))
                cols = [c.strip() for c in match.group(1).split(",") if c.strip()]
                row = {col: params_list[i] for i, col in enumerate(cols) if i < len(params_list)}
                artifact_id = str(row.get("artifact_id") or "")
                if artifact_id:
                    existing = self.artifact_rows.get(artifact_id, {})
                    self.artifact_rows[artifact_id] = {**existing, **row}
                return {"success": True, "meta": {"changes": 1}}
            return super().execute(sql, params, *args, **kwargs)

    return _ColumnAwareFakeD1()


@contextmanager
def _isolated_controller_external_runtime(
    *,
    bucket: Any,
    learning_d1: Any,
    ops_d1: Any,
    plan: dict[str, Any],
    input_identity: str,
) -> Iterator[dict[str, Any]]:
    """Bind real controller external full-fit path to FakeD1/FakeBucket and poison-pill Modal & HTTP webhooks."""
    import httpx
    import services
    from routers import retrain_trigger as rt
    from routers import walk_forward as wf
    from services import active8_full_fit_reuse, model_artifact_registry, retrain_lock

    counters: dict[str, Any] = {
        "webhooks_sent": 0,
        "modal_calls": 0,
        "released_locks": [],
    }

    class _PoisonModal(types.ModuleType):
        def __getattr__(self, name: str) -> Any:
            counters["modal_calls"] += 1
            raise AssertionError(f"modal_client.{name} must never be called in G-C3 external mode")

    def _forbid_http(label: str):
        def _deny(*args: Any, **kwargs: Any) -> Any:
            counters["webhooks_sent"] += 1
            raise AssertionError(f"outbound_webhook_forbidden_in_gc3:{label}")
        return _deny

    async def _forbid_async_http(*args: Any, **kwargs: Any) -> Any:
        counters["webhooks_sent"] += 1
        raise AssertionError("outbound_async_webhook_forbidden_in_gc3")

    def _load_meta_from_fake_bucket(metadata_path: str) -> dict[str, Any]:
        blob = bucket.blob(metadata_path)
        if not blob.exists():
            return {}
        try:
            parsed = json.loads(blob.download_as_text())
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}

    orig_sys_modal = sys.modules.get("services.modal_client")
    orig_svc_modal = getattr(services, "modal_client", None)
    orig_wf_learning = wf.LEARNING_D1_CLIENT
    orig_wf_ops = wf.OPS_D1_CLIENT
    orig_reg_d1 = model_artifact_registry.d1_client
    orig_reg_gcs = getattr(model_artifact_registry, "_load_artifact_metadata_from_gcs", None)
    orig_build_plan = wf.build_oof_full_fit_dispatch_plan
    orig_find_prior = active8_full_fit_reuse.find_prior_full_fit_receipt
    orig_identity = active8_full_fit_reuse.full_fit_input_identity
    orig_lock_release = retrain_lock.release
    orig_rt_lock = rt.retrain_lock
    orig_httpx_post = httpx.post
    orig_httpx_client_post = httpx.Client.post
    orig_httpx_async_post = httpx.AsyncClient.post
    orig_urlopen = urllib.request.urlopen

    poison = _PoisonModal("services.modal_client")
    sys.modules["services.modal_client"] = poison
    setattr(services, "modal_client", poison)
    wf.LEARNING_D1_CLIENT = learning_d1
    wf.OPS_D1_CLIENT = ops_d1
    model_artifact_registry.d1_client = learning_d1
    if orig_reg_gcs is not None:
        model_artifact_registry._load_artifact_metadata_from_gcs = _load_meta_from_fake_bucket
    wf.build_oof_full_fit_dispatch_plan = lambda _m, **_kw: plan
    active8_full_fit_reuse.find_prior_full_fit_receipt = lambda **_kw: None
    active8_full_fit_reuse.full_fit_input_identity = lambda _m, _p: input_identity
    retrain_lock.release = lambda key, expected_metadata=None: (
        counters["released_locks"].append((key, expected_metadata)) or True
    )
    rt.retrain_lock = retrain_lock
    httpx.post = _forbid_http("httpx.post")
    httpx.Client.post = _forbid_http("httpx.Client.post")
    httpx.AsyncClient.post = _forbid_async_http
    urllib.request.urlopen = _forbid_http("urllib.request.urlopen")

    try:
        yield counters
    finally:
        if orig_sys_modal is None:
            sys.modules.pop("services.modal_client", None)
        else:
            sys.modules["services.modal_client"] = orig_sys_modal
        if orig_svc_modal is not None:
            setattr(services, "modal_client", orig_svc_modal)
        wf.LEARNING_D1_CLIENT = orig_wf_learning
        wf.OPS_D1_CLIENT = orig_wf_ops
        model_artifact_registry.d1_client = orig_reg_d1
        if orig_reg_gcs is not None:
            model_artifact_registry._load_artifact_metadata_from_gcs = orig_reg_gcs
        wf.build_oof_full_fit_dispatch_plan = orig_build_plan
        active8_full_fit_reuse.find_prior_full_fit_receipt = orig_find_prior
        active8_full_fit_reuse.full_fit_input_identity = orig_identity
        retrain_lock.release = orig_lock_release
        rt.retrain_lock = orig_rt_lock
        httpx.post = orig_httpx_post
        httpx.Client.post = orig_httpx_client_post
        httpx.AsyncClient.post = orig_httpx_async_post
        urllib.request.urlopen = orig_urlopen


def check_gc3(
    input_dir: Path,
    *,
    candidates: Sequence[str] | None = None,
    live_sha: str | None = None,
    cohort_id: str | None = None,
    run_key: str | None = None,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run Gate G-C3 external full-fit branch verification using real controller code + FakeD1Client."""
    base = Path(input_dir)
    resolved_cohort: str | None = cohort_id
    resolved_live_sha: str | None = live_sha
    resolved_run_key: str | None = run_key
    try:
        if not base.is_dir():
            raise ValueError(f"missing_input_dir:{base}")

        ensure_controller_on_sys_path(repo_root)
        from routers import walk_forward as wf
        from services.r33_monthly_lifecycle import (
            artifacts_missing_pit_binding,
            candidate_registry_complete,
        )

        manifest = load_json_strict(base / "manifest.json", label="manifest")
        receipt = load_json_strict(base / "receipt.json", label="receipt")
        terminal_path_disk = base / "terminal.json"
        if not terminal_path_disk.is_file():
            raise ValueError("missing_file:terminal:terminal.json")
        terminal_raw_text = terminal_path_disk.read_text(encoding="utf-8")
        terminal_payload = json.loads(terminal_raw_text)
        if not isinstance(terminal_payload, dict):
            raise ValueError("json_not_object:terminal:terminal.json")

        pit_cert = load_json_strict(base / "pit_certification.json", label="pit_certification")
        selection_stamp = load_json_strict(base / "selection_stamp.json", label="selection_stamp")
        expected_registry = load_json_strict(base / "expected_release_registry.json", label="expected_release_registry")

        artifacts_dir = base / "artifacts"
        if not artifacts_dir.is_dir():
            raise ValueError("missing_directory:artifacts")

        resolved_cohort = str(cohort_id or manifest.get("cohort_id") or receipt.get("cohort_id") or "").strip()
        cutoff = str(receipt.get("knowledge_cutoff_date") or "").strip()
        run_id = str(receipt.get("run_id") or "").strip()
        if not resolved_cohort or not cutoff or not run_id:
            raise ValueError("gc3_identity_fields_missing")

        resolved_live_sha = (
            live_sha
            or str(manifest.get("producer_source_sha") or (manifest.get("prep_manifest") or {}).get("producer_source_sha") or receipt.get("live_sha") or "").strip()
            or None
        )
        resolved_run_key = run_key or str(receipt.get("run_key") or "").strip() or None

        release_models = (
            list(candidates)
            if candidates is not None
            else [str(m) for m in (receipt.get("release_models") or ())]
        )
        if not release_models:
            raise ValueError("gc3_release_models_empty")

        input_identity = str(receipt.get("input_identity") or "").strip()
        if not input_identity:
            raise ValueError("gc3_receipt_input_identity_missing")
        receipt_copy = {**receipt, "input_identity": input_identity}

        plan = {
            "status": "ready",
            "release_models": list(release_models),
            "model_profile_schema_version": manifest.get("model_profile_schema_version"),
            "promotion_eligible_models": list(receipt.get("promotion_eligible_models") or release_models),
            "tree_models": [],
            "feature_consensus": {},
            "train_model_groups": ["tree"],
            "artifact_lifecycle_targets": [],
            "promotion_evidence": {m: {"decision": "PASS"} for m in release_models},
        }

        FakeD1Client, _ = load_c4_fakes(repo_root)
        bucket = hydrate_fake_bucket_from_dir(artifacts_dir, repo_root=repo_root)
        learning_d1 = _make_column_aware_fake_d1(FakeD1Client)
        ops_d1 = _make_column_aware_fake_d1(FakeD1Client)

        receipt_gcs_path = f"walk_forward/oof_cohorts/{resolved_cohort}/full_fit/{cutoff}.json"
        terminal_gcs_path = f"walk_forward/oof_cohorts/{resolved_cohort}/full_fit/{cutoff}.{run_id}.terminal.json"
        bucket.store[receipt_gcs_path] = json.dumps(receipt_copy, sort_keys=True).encode("utf-8")

        failures: list[str] = []

        # Verify canonical sort_keys serialization of terminal.json.
        canonical_terminal = json.dumps(terminal_payload, sort_keys=True)
        if terminal_raw_text != canonical_terminal:
            failures.append("terminal_json_not_canonical_sort_keys")

        with _isolated_controller_external_runtime(
            bucket=bucket,
            learning_d1=learning_d1,
            ops_d1=ops_d1,
            plan=plan,
            input_identity=input_identity,
        ) as counters:
            # Phase 1: before terminal blob arrives -> pending + external_compute_pending=True.
            pending = asyncio.run(
                wf.dispatch_oof_full_fit_training(
                    manifest=manifest,
                    knowledge_cutoff_date=cutoff,
                    bucket=bucket,
                    lifecycle_cadence="monthly",
                    allow_new_dispatch=False,
                    candidate_only=True,
                    pit_certification=pit_cert,
                    release_models=release_models,
                    selection_stamp=selection_stamp,
                    full_fit_producer="colab",
                )
            )
            if pending.get("status") != "pending" or pending.get("external_compute_pending") is not True:
                failures.append(
                    f"pre_terminal_not_external_pending:status={pending.get('status')}:reason={pending.get('reason')}"
                )

            # Phase 2: publish canonical terminal blob and re-invoke controller external full-fit branch.
            bucket.store[terminal_gcs_path] = terminal_raw_text.encode("utf-8")
            completed = asyncio.run(
                wf.dispatch_oof_full_fit_training(
                    manifest=manifest,
                    knowledge_cutoff_date=cutoff,
                    bucket=bucket,
                    lifecycle_cadence="monthly",
                    allow_new_dispatch=False,
                    candidate_only=True,
                    pit_certification=pit_cert,
                    release_models=release_models,
                    selection_stamp=selection_stamp,
                    full_fit_producer="colab",
                )
            )

        webhooks_sent = int(counters["webhooks_sent"])
        modal_calls = int(counters["modal_calls"])

        actual_registry = completed.get("release_registry")
        registry_matches = actual_registry == expected_registry
        complete_ok = candidate_registry_complete(actual_registry, release_models)

        pit_sha = str(pit_cert.get("receipt_sha256") or "").strip().lower()
        pit_contract = (pit_cert.get("receipt") or {}).get("contract_version")
        missing_pit = (
            artifacts_missing_pit_binding(
                bucket,
                actual_registry,
                receipt_sha256=pit_sha,
                contract_version=pit_contract,
            )
            if isinstance(actual_registry, dict)
            else list(release_models)
        )

        updated_receipt = json.loads(bucket.store[receipt_gcs_path].decode("utf-8"))
        expected_terminal_sha = hashlib.sha256(terminal_raw_text.encode("utf-8")).hexdigest()

        if completed.get("status") != "completed":
            failures.append(f"controller_not_completed:status={completed.get('status')}:reason={completed.get('reason')}")
        if completed.get("retry_required") is not False:
            failures.append("retry_required_not_false")
        if not registry_matches:
            failures.append("release_registry_mismatch_verifier_expectation")
        if complete_ok is not True:
            failures.append("candidate_registry_complete_not_true")
        if missing_pit:
            failures.append(f"artifacts_missing_pit_binding:{','.join(missing_pit)}")
        if webhooks_sent != 0:
            failures.append(f"webhooks_sent_nonzero:{webhooks_sent}")
        if modal_calls != 0:
            failures.append(f"modal_calls_nonzero:{modal_calls}")
        if "function_call_id" in updated_receipt:
            failures.append("function_call_id_present_in_external_receipt")
        if updated_receipt.get("terminal_payload_path") != terminal_gcs_path:
            failures.append("receipt_terminal_payload_path_mismatch")
        if updated_receipt.get("terminal_payload_checksum") != expected_terminal_sha:
            failures.append("receipt_terminal_payload_checksum_mismatch")

        passed = not failures
        reason = "gc3_external_full_fit_registry_complete_zero_webhooks" if passed else ";".join(failures)
        row = GateRow(
            gate="G-C3",
            passed=passed,
            reason=reason,
            metrics={
                "release_model_count": len(release_models),
                "release_registry_matches_expected": registry_matches,
                "candidate_registry_complete": complete_ok,
                "artifacts_missing_pit_binding_count": len(missing_pit),
                "webhooks_sent": webhooks_sent,
                "modal_calls": modal_calls,
                "fake_d1_artifact_rows_written": len(learning_d1.artifact_rows),
                "unverified_stub_count": len(GC3_UNVERIFIED_STUBS),
            },
            details={
                "cohort_id": resolved_cohort,
                "run_id": run_id,
                "cutoff": cutoff,
                "terminal_payload_path": updated_receipt.get("terminal_payload_path"),
                "terminal_payload_checksum": updated_receipt.get("terminal_payload_checksum"),
                "missing_pit_models": missing_pit,
                "unverified_components": list(GC3_UNVERIFIED_STUBS),
                "stub_disclosure": GC3_STUB_DISCLOSURE,
            },
            evidence_level=EVIDENCE_VERIFIED,
        )
        return build_gate_report(
            script="check_gc3",
            input_dir=base,
            gates=[row],
            inferred_notes=[GC3_STUB_DISCLOSURE],
            live_sha=resolved_live_sha,
            cohort_id=resolved_cohort,
            run_key=resolved_run_key,
        )

    except Exception as exc:  # noqa: BLE001 - fail-closed
        row = GateRow(
            gate="G-C3",
            passed=False,
            reason=f"gc3_check_failed:{type(exc).__name__}:{exc}",
            details={
                "error": str(exc),
                "unverified_components": list(GC3_UNVERIFIED_STUBS),
                "stub_disclosure": GC3_STUB_DISCLOSURE,
            },
            evidence_level=EVIDENCE_VERIFIED,
        )
        return build_gate_report(
            script="check_gc3",
            input_dir=base,
            gates=[row],
            inferred_notes=[GC3_STUB_DISCLOSURE],
            live_sha=resolved_live_sha,
            cohort_id=resolved_cohort,
            run_key=resolved_run_key,
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="check_gc3",
        description="G-C3 rehearsal checker: controller external full-fit branch with FakeD1Client and 0 webhooks",
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Input directory with manifest/receipt/terminal/artifacts")
    parser.add_argument("--candidates", default=None, help="Optional comma-separated release model list override")
    parser.add_argument("--candidates-file", type=Path, default=None, help="Optional file containing release model list")
    parser.add_argument("--live-sha", default=None, help="Optional live SHA provenance tag")
    parser.add_argument("--cohort-id", default=None, help="Optional cohort_id provenance tag")
    parser.add_argument("--run-key", default=None, help="Optional run_key provenance tag")
    parser.add_argument("--output", type=Path, default=None, help="Output JSON path (stdout if omitted)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    try:
        candidates = parse_candidate_list(
            candidates_csv=args.candidates,
            candidates_file=args.candidates_file,
        )
    except ValueError as exc:
        report = build_gate_report(
            script="check_gc3",
            input_dir=args.input_dir,
            gates=[GateRow(gate="G-C3", passed=False, reason=str(exc))],
            live_sha=args.live_sha,
            cohort_id=args.cohort_id,
            run_key=args.run_key,
        )
        text = write_gate_report(report, args.output)
        if args.output is None:
            sys.stdout.write(text)
        return 1

    report = check_gc3(
        args.input_dir,
        candidates=candidates,
        live_sha=args.live_sha,
        cohort_id=args.cohort_id,
        run_key=args.run_key,
    )
    text = write_gate_report(report, args.output)
    if args.output is None:
        sys.stdout.write(text)
    return 0 if report["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
