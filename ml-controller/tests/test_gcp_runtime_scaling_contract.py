import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def test_runtime_scaling_manifest_matches_scheduler_and_warm_ownership() -> None:
    scaling = json.loads((ROOT / "infra" / "gcp-runtime-scaling.json").read_text(encoding="utf-8"))
    identities = json.loads((ROOT / "infra" / "gcp-runtime-identities.json").read_text(encoding="utf-8"))

    schedules = {row["name"]: row["job"] for row in scaling["schedules"]}
    assert schedules == identities["scheduler_oauth_callers"]
    assert scaling["scaler_jobs"]["realtime-runtime-min-1"]["services"] == ["shioaji-proxy"]
    assert "stockvision-execution-gateway" not in {
        service
        for job in scaling["scaler_jobs"].values()
        if job["desired_min"] > 0
        for service in job["services"]
    }
    assert scaling["service_policies"]["shioaji-proxy"]["cpu_allocation"] == "continuous"
    assert scaling["service_policies"]["shioaji-proxy"]["warm_enabled"] is True
    assert scaling["service_policies"]["stockvision-execution-gateway"]["cpu_allocation"] == "continuous"
    assert scaling["service_policies"]["stockvision-execution-gateway"]["warm_enabled"] is False
    assert scaling["scaler_jobs"]["realtime-runtime-min-1"]["calendar_gate"] == "twse_fail_open_min_1"

    assert "ml-controller-monthly-min-1" not in scaling["scaler_jobs"]
    assert "ml-controller-monthly-min-0" not in scaling["scaler_jobs"]

    retired_weekend_ids = {
        "ml-controller-min-1-monthly-sat",
        "ml-controller-min-0-monthly-sat",
        "ml-controller-min-1-sunday-research",
        "ml-controller-min-0-sunday-research",
    }
    schedule_by_name = {row["name"]: row["cron"] for row in scaling["schedules"]}
    delete_ids = set(scaling["delete_schedule_ids"])
    assert retired_weekend_ids.isdisjoint(schedule_by_name)
    assert retired_weekend_ids <= delete_ids

    weekend_policy = scaling["weekend_window_policy"]
    assert weekend_policy["enabled"] is False
    assert weekend_policy["classification"] == "retired_low_value_warm_window"
    assert set(weekend_policy["retired_schedule_ids"]) == retired_weekend_ids
    assert weekend_policy["rollback"]["condition"] == "weekend_scheduler_ticket_error_matching_timeout_or_deadline"
    assert "sync_gcp_runtime_scalers.ps1 -Apply" in weekend_policy["rollback"]["action"]

    for row in scaling["schedules"]:
        job = scaling["scaler_jobs"][row["job"]]
        if job["desired_min"] > 0:
            cron = row["cron"].strip().lower()
            assert "saturday" not in cron and "sunday" not in cron, f"weekend cron for warm job: {row}"
            fields = cron.split()
            if len(fields) == 5:
                dow = fields[4]
                assert dow != "*" and not any(tok in dow for tok in ("0", "6", "7", "sat", "sun")), (
                    f"weekend DOW in warm schedule: {row}"
                )

    assert schedule_by_name["ml-controller-min-1-trading-open"] == "40 8 * * 1-5"
    assert schedule_by_name["ml-controller-min-0-trading-midday"] == "40 13 * * 1-5"
    assert schedule_by_name["ml-controller-min-0-night"] == "0 0 * * 2-6"
    assert schedule_by_name["realtime-runtime-min-1-trading-open"] == "30 8 * * 1-5"
    assert schedule_by_name["realtime-runtime-min-0-trading-close"] == "31 13 * * 1-5"
    warm_policy = scaling["trading_warm_window_policy"]
    assert warm_policy["source"] == "cloud_run_request_logs"
    assert warm_policy["correctness_owner"] == "durable_queue_and_terminal_receipt"
    assert warm_policy["rollback"]["restore_cron"] == "0 14 * * 1-5"
    assert warm_policy["late_window_request_classification"] == "manual_or_research_non_correctness_path"


def test_scaler_has_repository_scoped_pull_permission_and_fail_open_calendar() -> None:
    identities = json.loads((ROOT / "infra" / "gcp-runtime-identities.json").read_text(encoding="utf-8"))
    cutover = (ROOT / "scripts" / "cutover_gcp_runtime_identities.ps1").read_text(encoding="utf-8")
    sync = (ROOT / "scripts" / "sync_gcp_runtime_scalers.ps1").read_text(encoding="utf-8")

    assert identities["artifact_registry_readers"]["scaler"] == ["cloud-run-source-deploy"]
    assert '"artifacts", "repositories", "add-iam-policy-binding"' in cutover
    assert "--role=roles/artifactregistry.reader" in cutover
    assert '*) desired=1; echo "TWSE calendar unavailable; fail-open min=1"' in sync
    assert '"artifacts", "repositories", "add-iam-policy-binding"' in sync
    assert '"--role=roles/artifactregistry.reader"' in sync
    assert "scaler Artifact Registry reader binding missing after apply" in sync
    assert "& gcloud run jobs list" in sync
    assert "& gcloud scheduler jobs list" in sync
    assert '"scheduler", "jobs", $verb, "http"' in sync
    assert "gcloud run jobs describe $jobName" not in sync
    assert '.Replace("`r`n", "`n").Replace("`r", "`n")' in sync
    assert "warm-disabled service cannot be in min-1 job" in sync
    assert 'first_saturday_only' in sync
    assert 'TZ=Asia/Taipei date +%d' in sync
    assert '[switch]$DryRun' in sync
    assert 'Specify exactly one of -DryRun or -Apply' in sync
    assert 'if ($Apply -eq $DryRun)' in sync
    assert '--clear-message-body' in sync
    assert 'if ($verb -eq "update" -and -not $hasBody)' in sync


def test_sync_scalers_clears_legacy_body_on_update_and_passes_iac_drift_readback(tmp_path: Path) -> None:
    import os
    import shutil
    import subprocess
    import sys

    pwsh = shutil.which("pwsh")
    if not pwsh:
        import pytest
        pytest.skip("pwsh not available")

    scaling = json.loads((ROOT / "infra" / "gcp-runtime-scaling.json").read_text(encoding="utf-8"))
    manifest = json.loads((ROOT / "infra" / "gcp-scheduler-jobs.json").read_text(encoding="utf-8"))
    project = scaling["project_id"]
    region = scaling["region"]
    scaler_sa = scaling["scaler_service_account"]

    # Build initial live scheduler state reproducing prod Check 7 FAIL:
    # - 4 existing scalers carrying legacy httpTarget.body="e30=" ("{}")
    # - 1 missing scaler (to verify `create` does NOT receive --clear-message-body)
    # - 4 retired weekend schedules from delete_schedule_ids still live
    # - all managed Worker schedules from gcp-scheduler-jobs.json preserved untouched
    import importlib.util

    drift_test_spec = importlib.util.spec_from_file_location(
        "_drift_test_helper", Path(__file__).resolve().with_name("test_scheduler_iac_drift_readback.py")
    )
    assert drift_test_spec is not None and drift_test_spec.loader is not None
    drift_test_mod = importlib.util.module_from_spec(drift_test_spec)
    drift_test_spec.loader.exec_module(drift_test_mod)
    live_jobs = drift_test_mod._build_matching_live_jobs(manifest, scaling)
    missing_scaler_name = scaling["schedules"][-1]["name"]
    existing_scaler_names = {s["name"] for s in scaling["schedules"][:-1]}
    live_jobs = [j for j in live_jobs if not j["name"].endswith(f"/jobs/{missing_scaler_name}")]
    for job in live_jobs:
        jid = job["name"].rsplit("/jobs/", 1)[1]
        if jid in existing_scaler_names:
            job["httpTarget"]["body"] = "e30="
    retired_ids = [sid for sid in scaling["delete_schedule_ids"] if sid != "ml-controller-min-1-evening"]
    for rid in retired_ids:
        live_jobs.append({
            "name": f"projects/{project}/locations/{region}/jobs/{rid}",
            "schedule": "0 8 * * 6",
            "timeZone": scaling["timezone"],
            "state": "ENABLED",
            "httpTarget": {
                "uri": f"https://{region}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/{project}/jobs/ml-controller-min-1:run",
                "httpMethod": "POST",
                "oauthToken": {"serviceAccountEmail": scaler_sa},
            },
        })

    state_file = tmp_path / "live_jobs.json"
    log_file = tmp_path / "gcloud_calls.jsonl"
    state_file.write_text(json.dumps(live_jobs), encoding="utf-8")
    log_file.write_text("", encoding="utf-8")

    # Pre-Apply Check 7 readback MUST FAIL with retired_still_live + missing + httpTarget.body drift.
    pre_proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "scheduler_iac_drift_readback.py"),
            "--manifest", str(ROOT / "infra" / "gcp-scheduler-jobs.json"),
            "--scaling", str(ROOT / "infra" / "gcp-runtime-scaling.json"),
            "--live-json", str(state_file),
        ],
        capture_output=True, text=True, check=False,
    )
    assert pre_proc.returncode == 1
    pre_report = json.loads(pre_proc.stdout)
    assert pre_report["retired_still_live"] == sorted(retired_ids)
    assert pre_report["missing"] == [missing_scaler_name]
    for name in existing_scaler_names:
        assert pre_report["parity_drift"].get(name) == ["httpTarget.body"]

    # Fake gcloud stub mutating state_file for scheduler jobs update/create/delete.
    bindir = tmp_path / "bin"
    bindir.mkdir()
    gcloud_stub = bindir / "gcloud"
    gcloud_stub.write_text(
        f"""#!{sys.executable}
import json, os, sys
args = sys.argv[1:]
state_path = os.environ["FAKE_STATE"]
log_path = os.environ["FAKE_LOG"]
with open(log_path, "a", encoding="utf-8") as fh:
    fh.write(json.dumps(args) + "\\n")
jobs = json.loads(open(state_path, encoding="utf-8").read())

def _opt(prefix):
    for a in args:
        if a.startswith(prefix):
            return a.split("=", 1)[1]
    return ""

if args[:3] == ["artifacts", "repositories", "get-iam-policy"]:
    print(json.dumps({{"bindings": [{{"role": "roles/artifactregistry.reader", "members": ["serviceAccount:{scaler_sa}"]}}]}}))
elif args[:3] == ["run", "jobs", "list"]:
    print("")
elif args[:3] == ["run", "jobs", "get-iam-policy"]:
    print(json.dumps({{"bindings": [{{"role": "roles/run.invoker", "members": ["serviceAccount:{scaler_sa}"]}}]}}))
elif args[:3] == ["scheduler", "jobs", "list"]:
    for j in jobs:
        print(j["name"])
elif args[:4] == ["scheduler", "jobs", "update", "http"]:
    name = args[4]
    for j in jobs:
        if j["name"].rsplit("/jobs/", 1)[1] == name:
            j["schedule"] = _opt("--schedule=")
            j["timeZone"] = _opt("--time-zone=")
            j["httpTarget"]["uri"] = _opt("--uri=")
            j["httpTarget"]["httpMethod"] = _opt("--http-method=")
            j["httpTarget"]["oauthToken"] = {{
                "serviceAccountEmail": _opt("--oauth-service-account-email="),
                "scope": _opt("--oauth-token-scope="),
            }}
            if "--clear-message-body" in args:
                j["httpTarget"].pop("body", None)
    open(state_path, "w", encoding="utf-8").write(json.dumps(jobs))
elif args[:4] == ["scheduler", "jobs", "create", "http"]:
    if "--clear-message-body" in args:
        sys.stderr.write("ERROR: unrecognized arguments: --clear-message-body\\n")
        sys.exit(2)
    name = args[4]
    jobs.append({{
        "name": f"projects/{project}/locations/{region}/jobs/{{name}}",
        "schedule": _opt("--schedule="),
        "timeZone": _opt("--time-zone="),
        "state": "ENABLED",
        "httpTarget": {{
            "uri": _opt("--uri="),
            "httpMethod": _opt("--http-method="),
            "oauthToken": {{
                "serviceAccountEmail": _opt("--oauth-service-account-email="),
                "scope": _opt("--oauth-token-scope="),
            }},
        }},
    }})
    open(state_path, "w", encoding="utf-8").write(json.dumps(jobs))
elif args[:3] == ["scheduler", "jobs", "delete"]:
    name = args[3]
    jobs = [j for j in jobs if j["name"].rsplit("/jobs/", 1)[1] != name]
    open(state_path, "w", encoding="utf-8").write(json.dumps(jobs))
""",
        encoding="utf-8",
    )
    gcloud_stub.chmod(0o755)

    env = {
        **os.environ,
        "PATH": f"{bindir}:{os.environ.get('PATH', '')}",
        "FAKE_STATE": str(state_file),
        "FAKE_LOG": str(log_file),
    }
    apply_proc = subprocess.run(
        [pwsh, "-NoProfile", "-File", str(ROOT / "scripts" / "sync_gcp_runtime_scalers.ps1"), "-Apply"],
        env=env, capture_output=True, text=True, check=False, timeout=60,
    )
    assert apply_proc.returncode == 0, f"stdout={apply_proc.stdout}\nstderr={apply_proc.stderr}"

    calls = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    update_calls = [c for c in calls if c[:4] == ["scheduler", "jobs", "update", "http"]]
    create_calls = [c for c in calls if c[:4] == ["scheduler", "jobs", "create", "http"]]
    delete_calls = [c for c in calls if c[:3] == ["scheduler", "jobs", "delete"]]

    assert {c[4] for c in update_calls} == existing_scaler_names
    assert all("--clear-message-body" in c for c in update_calls)
    assert {c[4] for c in create_calls} == {missing_scaler_name}
    assert all("--clear-message-body" not in c for c in create_calls)
    assert {c[3] for c in delete_calls} == set(retired_ids)

    # Post-Apply Check 7 readback MUST turn GREEN (exit 0, zero drift).
    post_proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "scheduler_iac_drift_readback.py"),
            "--manifest", str(ROOT / "infra" / "gcp-scheduler-jobs.json"),
            "--scaling", str(ROOT / "infra" / "gcp-runtime-scaling.json"),
            "--live-json", str(state_file),
        ],
        capture_output=True, text=True, check=False,
    )
    assert post_proc.returncode == 0, f"post-apply readback failed: {post_proc.stdout} {post_proc.stderr}"
    post_report = json.loads(post_proc.stdout)
    assert post_report["orphans"] == []
    assert post_report["missing"] == []
    assert post_report["retired_still_live"] == []
    assert post_report["parity_drift"] == {}


def test_controller_deploy_reads_service_level_scaling_without_owning_dynamic_min() -> None:
    deploy = (ROOT / "deploy_ml_controller.sh").read_text(encoding="utf-8")

    assert 'service_annotations.get("run.googleapis.com/minScale"' in deploy
    assert 'service_annotations.get("run.googleapis.com/maxScale"' in deploy
    service_deploy = deploy.split('gcloud run deploy "$SERVICE"', 1)[1].split("Step 2/4", 1)[0]
    # a65defc5b pins the candidate revision floor to zero (scripts/runtime_min_policy.py
    # then verifies every served revision floor is zero); the dynamic service-level min
    # stays unowned by deploy.
    assert service_deploy.count("--min-instances=0") == 1
    assert "--min" not in service_deploy.replace("--min-instances=0", "")
    assert "--max" not in service_deploy
