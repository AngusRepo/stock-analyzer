import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def test_no_runtime_workload_uses_default_compute_identity() -> None:
    contract = json.loads((ROOT / "infra" / "gcp-runtime-identities.json").read_text(encoding="utf-8"))
    default_email = contract["default_compute_identity"]["email"]
    accounts = contract["service_accounts"]

    for alias in contract["services"].values():
        assert accounts[alias] != default_email
    for alias in contract["jobs"].values():
        assert accounts[alias] != default_email
    assert len(contract["scheduler_oauth_callers"]) == 5
    assert "ml-controller-min-1-evening" not in contract["scheduler_oauth_callers"]
    assert set(contract["scheduler_oauth_callers"].values()) == {
        "ml-controller-min-0",
        "ml-controller-min-1",
        "realtime-runtime-min-0",
        "realtime-runtime-min-1",
    }
    assert "roles/editor" in contract["default_compute_identity"]["forbidden_project_roles"]
    assert contract["project_roles"]["builder"] == ["roles/run.builder"]

    pipeline_secrets = set(contract["secret_access"]["pipeline"])
    assert "stockvision-github-token" in pipeline_secrets
    assert "stockvision-ml-service-secret" not in pipeline_secrets
    assert "stockvision-gemini-api-key" not in pipeline_secrets
    assert "stockvision-anthropic-api-key" not in pipeline_secrets
    # deploy_ml_controller.sh binds ML_SERVICE_SECRET and MONITORING_CONTROLLER_READ_TOKEN on controller service only.
    assert "stockvision-ml-service-token" in contract["secret_access"]["controller"]
    assert "stockvision-monitoring-controller-read-token" in contract["secret_access"]["controller"]
    for alias, secrets in contract["secret_access"].items():
        if alias != "controller":
            assert "stockvision-monitoring-controller-read-token" not in secrets


def test_controller_override_role_covers_every_invoked_job() -> None:
    contract = json.loads((ROOT / "infra" / "gcp-runtime-identities.json").read_text(encoding="utf-8"))
    role_id = "stockvisionJobOverrideRunner"

    assert set(contract["job_override_invokers"]["controller"]) == set(contract["job_invokers"]["controller"])
    assert set(contract["job_override_invokers"]["controller"].values()) == {role_id}
    assert set(contract["custom_roles"][role_id]["permissions"]) == {
        "run.jobs.run",
        "run.jobs.runWithOverrides",
    }

    # Board #909 (M1-c): pipeline SA needs bucket-scoped storage.buckets.get (least privilege)
    # to read soft_delete_policy before GCS retention cleanup.
    meta_role = "stockvisionModelsBucketMetadataReader"
    assert set(contract["custom_roles"][meta_role]["permissions"]) == {"storage.buckets.get"}
    assert contract["bucket_metadata_readers"] == {"pipeline": meta_role}
    cutover = (ROOT / "scripts" / "cutover_gcp_runtime_identities.ps1").read_text(encoding="utf-8")
    assert "bucket_metadata_readers" in cutover


def test_controller_deploy_is_fail_closed_on_identity_and_provenance() -> None:
    script = (ROOT / "deploy_ml_controller.sh").read_text(encoding="utf-8")

    assert '--service-account="$SERVICE_RUNTIME_SERVICE_ACCOUNT"' in script
    assert '--service-account="$JOB_RUNTIME_SERVICE_ACCOUNT"' in script
    assert '--build-service-account="projects/${GCP_PROJECT_ID}/serviceAccounts/${BUILD_SERVICE_ACCOUNT}"' in script
    assert "*-compute@developer.gserviceaccount.com*" in script
    assert "PRODUCTION_BRANCH" in script
    assert 'CANONICAL_PRODUCTION_BRANCH="${CANONICAL_PRODUCTION_BRANCH:-main}"' in script
    assert 'ALLOW_NON_MAIN_PRODUCTION_DEPLOY="${ALLOW_NON_MAIN_PRODUCTION_DEPLOY:-0}"' in script
    assert 'show-ref --verify --quiet "$CANONICAL_REMOTE_REF"' in script
    assert 'merge-base --is-ancestor "$CANONICAL_REMOTE_REF" "$SOURCE_SHA"' in script
    assert "canonical production deploy requires HEAD=" in script
    assert "STOCKVISION_SOURCE_SHA" in script
    assert "STOCKVISION_SCHEDULER_MANIFEST_SHA256" in script
    assert 'PYTHONIOENCODING="${PYTHONIOENCODING:-utf-8}"' in script
    assert script.count('--update-labels="$PROVENANCE_LABELS"') == 11
    assert script.count('--labels="$PROVENANCE_LABELS"') == 9


def test_every_shared_cloud_run_job_receives_release_provenance_labels() -> None:
    script = (ROOT / "deploy_ml_controller.sh").read_text(encoding="utf-8")

    # Service + primary pipeline Job + nine shared Job update paths.
    assert script.count('--update-labels="$PROVENANCE_LABELS"') == 11
    # All nine shared Job create paths carry the same release identity.
    assert script.count('--labels="$PROVENANCE_LABELS"') == 9


def test_cutover_requires_explicit_apply_and_separate_role_removal() -> None:
    script = (ROOT / "scripts" / "cutover_gcp_runtime_identities.ps1").read_text(encoding="utf-8")

    assert "[switch]$Apply" in script
    assert "[switch]$RemoveDefaultComputeRoles" in script
    assert "if (-not $Apply)" in script
    assert "still uses $defaultEmail" in script
    assert "--oauth-service-account-email=$scalerEmail" in script
    assert '@("roles/run.invoker", "roles/run.viewer")' in script
    assert "function Assert-LiveSecretCoverage" in script
    assert script.index("Assert-LiveSecretCoverage") < script.index("Ensure-ServiceAccount $property.Name")
    assert '$ready -eq "True"' in script
    assert "function Invoke-GcloudWithRetry" in script
    assert script.count("Invoke-GcloudWithRetry @(") == 3
    assert "function Get-ServingRevisionIdentityMismatches" in script
    assert "gcloud run revisions describe" in script
    assert '"update-traffic", $entry.Name' in script
    assert '"--to-latest"' in script
    assert "Assert-ServiceServingIdentity" in script
    assert "serving revision identity drift" in script


def test_weekend_warm_schedules_and_monthly_scaler_jobs_retired() -> None:
    contract = json.loads((ROOT / "infra" / "gcp-runtime-identities.json").read_text(encoding="utf-8"))
    retired_schedules = {
        "ml-controller-min-1-monthly-sat",
        "ml-controller-min-0-monthly-sat",
        "ml-controller-min-1-sunday-research",
        "ml-controller-min-0-sunday-research",
    }
    retired_jobs = {
        "ml-controller-monthly-min-0",
        "ml-controller-monthly-min-1",
    }
    assert retired_schedules.isdisjoint(contract["scheduler_oauth_callers"])
    assert retired_jobs.isdisjoint(contract["jobs"])


def test_broker_credentials_are_isolated_to_execution_gateway() -> None:
    import subprocess

    contract = json.loads((ROOT / "infra" / "gcp-runtime-identities.json").read_text(encoding="utf-8"))
    broker_secrets = {
        "stockvision-finlab-exec-shioaji-api-key",
        "stockvision-finlab-exec-shioaji-secret-key",
        "stockvision-finlab-exec-shioaji-account-id",
        "stockvision-finlab-exec-shioaji-cert-person-id",
        "stockvision-finlab-exec-shioaji-cert-password",
        "stockvision-finlab-exec-shioaji-cert-pfx",
    }
    relay_tokens = {
        "stockvision-shioaji-proxy-service-token",
        "stockvision-execution-gateway-service-token",
    }

    controller_secrets = set(contract["secret_access"]["controller"])
    pipeline_secrets = set(contract["secret_access"]["pipeline"])
    gateway_secrets = set(contract["secret_access"]["execution_gateway"])

    assert controller_secrets.isdisjoint(broker_secrets)
    assert pipeline_secrets.isdisjoint(broker_secrets)
    assert broker_secrets <= gateway_secrets
    assert relay_tokens <= controller_secrets
    assert relay_tokens <= pipeline_secrets

    script = (ROOT / "deploy_ml_controller.sh").read_text(encoding="utf-8")
    for forbidden in (
        "finlab-exec-shioaji",
        "SHIOAJI_CERT_PATH",
        "SHIOAJI_SECRET_BINDINGS",
        "/secrets/shioaji/",
    ):
        assert forbidden not in script

    # Render variable definitions from deploy_ml_controller.sh without calling gcloud.
    var_block_lines = []
    for line in script.splitlines():
        if line.startswith("gcloud_runtime_env_vars()"):
            break
        var_block_lines.append(line)
    render_script = "\n".join(var_block_lines) + (
        '\nprintf "RUN=%s\\nSVC=%s\\n" "$RUN_SECRET_BINDINGS" "$SERVICE_SECRET_BINDINGS"\n'
    )
    rendered = subprocess.run(
        ["bash", "-euo", "pipefail", "-c", render_script],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    rendered_map = dict(line.split("=", 1) for line in rendered.strip().splitlines())
    for key in ("RUN", "SVC"):
        entries = [entry for entry in rendered_map[key].split(",") if entry]
        assert not any(entry.startswith("SHIOAJI_") for entry in entries)
        assert "/secrets/shioaji/" not in rendered_map[key]
    assert "ML_SERVICE_SECRET=" in rendered_map["SVC"]
    assert "RETRAIN_CALLBACK_TOKEN=" in rendered_map["SVC"]
    assert "MONITORING_CONTROLLER_READ_TOKEN=" in rendered_map["SVC"]
    assert "MONITORING_CONTROLLER_READ_TOKEN=" not in rendered_map["RUN"]


def test_deploy_ml_controller_never_binds_retired_gemini_api_key() -> None:
    script = (ROOT / "deploy_ml_controller.sh").read_text(encoding="utf-8")

    assert "GEMINI_API_KEY" not in script
    assert "stockvision-gemini-api-key" not in script


def test_every_application_job_and_deploy_secret_is_declared_in_runtime_identities() -> None:
    import importlib.util
    import subprocess

    spec = importlib.util.spec_from_file_location(
        "application_job_inventory", ROOT / "tools" / "application_job_inventory.py"
    )
    assert spec is not None and spec.loader is not None
    inventory = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(inventory)

    contract = json.loads((ROOT / "infra" / "gcp-runtime-identities.json").read_text(encoding="utf-8"))
    app_jobs = set(inventory.APPLICATION_JOBS.keys())
    assert app_jobs >= {
        "l4-distribution-refresh",
        "dataset-snapshot-export",
        "weekly-backtest-research",
        "s12-structure-batch",
        "strategy-mining-research",
    }

    # Every application job in tools/application_job_inventory.py must be declared in
    # jobs (running under pipeline SA), job_invokers.controller, and job_override_invokers.controller.
    for job_name in sorted(app_jobs):
        assert contract["jobs"].get(job_name) == "pipeline", f"missing/wrong SA in jobs: {job_name}"
        assert job_name in contract["job_invokers"]["controller"], f"missing in job_invokers.controller: {job_name}"
        assert contract["job_override_invokers"]["controller"].get(job_name) == "stockvisionJobOverrideRunner", (
            f"missing/wrong role in job_override_invokers.controller: {job_name}"
        )

    # Render all secret binding variables from deploy_ml_controller.sh without calling gcloud.
    script = (ROOT / "deploy_ml_controller.sh").read_text(encoding="utf-8")
    var_block_lines = []
    for line in script.splitlines():
        if line.startswith("gcloud_runtime_env_vars()"):
            break
        var_block_lines.append(line)
    render_script = "\n".join(var_block_lines) + (
        '\nprintf "SVC=%s\\nRUN=%s\\nMINING=%s\\nS12=%s\\nBACKTEST=%s\\n" '
        '"$SERVICE_SECRET_BINDINGS" "$RUN_SECRET_BINDINGS" '
        '"$STRATEGY_MINING_SECRET_BINDINGS" "$S12_STRUCTURE_SECRET_BINDINGS" '
        '"$BACKTEST_RESEARCH_SECRET_BINDINGS"\n'
    )
    rendered = subprocess.run(
        ["bash", "-euo", "pipefail", "-c", render_script],
        check=True, capture_output=True, text=True,
    ).stdout

    def _secret_names(binding_csv: str) -> set[str]:
        return {
            entry.split("=", 1)[1].split(":", 1)[0]
            for entry in binding_csv.split(",")
            if "=" in entry
        }

    rendered_map = {k: _secret_names(v) for k, v in (line.split("=", 1) for line in rendered.strip().splitlines())}
    controller_secrets = set(contract["secret_access"]["controller"])
    pipeline_secrets = set(contract["secret_access"]["pipeline"])

    assert rendered_map["SVC"] <= controller_secrets, sorted(rendered_map["SVC"] - controller_secrets)
    required_pipeline = (
        rendered_map["RUN"]
        | rendered_map["MINING"]
        | rendered_map["S12"]
        | rendered_map["BACKTEST"]
    )
    assert required_pipeline <= pipeline_secrets, sorted(required_pipeline - pipeline_secrets)
    # Explicitly assert strategy-mining-research's 3 aligned secrets are present on pipeline.
    assert {
        "finlab-refresh-token",
        "finlab-session-id",
        "stockvision-strategy-mining-callback-token",
    } <= pipeline_secrets

    # Strict #584 least-privilege guard: zero broker credentials on controller or pipeline.
    forbidden_broker_secrets = {
        "stockvision-finlab-exec-shioaji-api-key",
        "stockvision-finlab-exec-shioaji-secret-key",
        "stockvision-finlab-exec-shioaji-account-id",
        "stockvision-finlab-exec-shioaji-cert-person-id",
        "stockvision-finlab-exec-shioaji-cert-password",
        "stockvision-finlab-exec-shioaji-cert-pfx",
        "stockvision-shioaji-api-key",
        "stockvision-shioaji-secret-key",
        "stockvision-shioaji-account-id",
        "stockvision-shioaji-person-id",
    }
    assert controller_secrets.isdisjoint(forbidden_broker_secrets)
    assert pipeline_secrets.isdisjoint(forbidden_broker_secrets)


def test_cloudsql_stage1_iam_condition_and_forbidden_roles_contract() -> None:
    """SPEC §3.9 / SECURITY_REVIEW S-B, S-E, S-H: runtime SAs have conditional Cloud SQL roles and forbidden broad roles."""
    contract = json.loads((ROOT / "infra" / "gcp-runtime-identities.json").read_text(encoding="utf-8"))

    # 1. Dedicated HMAC secret only on controller & pipeline SAs, never on proxy/research/gateway.
    hmac_secret = "stockvision-pg-mirror-hmac-key"
    assert hmac_secret in contract["secret_access"]["controller"]
    assert hmac_secret in contract["secret_access"]["pipeline"]
    for isolated_alias in ("shioaji_proxy", "shioaji_research", "execution_gateway"):
        assert hmac_secret not in contract["secret_access"][isolated_alias]

    # 2. Cloud SQL IAM bindings scoped strictly to stockvision-pg-formal via IAM condition.
    cs = contract["cloudsql_iam_bindings"]
    assert cs["instance"] == "stockvision-pg-formal"
    assert set(cs["roles"]) == {"roles/cloudsql.client", "roles/cloudsql.instanceUser"}
    assert set(cs["service_accounts"]) == {"controller", "pipeline"}
    cond_expr = cs["condition"]["expression"]
    assert "stockvision-pg-formal" in cond_expr
    assert "resource.name ==" in cond_expr

    # 3. Forbidden project roles explicitly guard controller & pipeline SAs against broad/admin Cloud SQL roles.
    required_forbidden = {
        "roles/cloudsql.admin",
        "roles/cloudsql.editor",
        "roles/editor",
        "roles/owner",
    }
    forbidden_map = contract["forbidden_project_roles"]
    for alias in ("controller", "pipeline"):
        declared_forbidden = set(forbidden_map[alias])
        assert required_forbidden <= declared_forbidden, f"{alias} missing forbidden roles: {required_forbidden - declared_forbidden}"
        granted_project_roles = set(contract.get("project_roles", {}).get(alias, []))
        assert granted_project_roles.isdisjoint(declared_forbidden)
        assert set(cs["roles"]).isdisjoint(declared_forbidden)


def test_cutover_script_applies_and_verifies_cloudsql_bindings_and_forbidden_roles(tmp_path: Path) -> None:
    """F6: cutover_gcp_runtime_identities.ps1 applies cloudsql_iam_bindings and enforces top-level forbidden_project_roles."""
    import os
    import shutil
    import stat
    import subprocess

    script_path = ROOT / "scripts" / "cutover_gcp_runtime_identities.ps1"
    script = script_path.read_text(encoding="utf-8")
    assert "$contract.cloudsql_iam_bindings" in script
    assert "$contract.forbidden_project_roles" in script
    assert "function Format-GcloudConditionArg" in script
    assert "function Assert-CloudSqlBindingsAndForbiddenRoles" in script
    assert "--condition=$conditionArg" in script
    assert "gcloud projects get-iam-policy $project --format=json" in script

    pwsh = shutil.which("pwsh")
    assert pwsh is not None, "pwsh is required to verify cutover_gcp_runtime_identities.ps1"

    contract = json.loads((ROOT / "infra" / "gcp-runtime-identities.json").read_text(encoding="utf-8"))
    cs = contract["cloudsql_iam_bindings"]
    dry = subprocess.run(
        [pwsh, "-NoProfile", "-File", str(script_path)],
        check=True,
        capture_output=True,
        text=True,
    )
    out = dry.stdout
    for alias in ("controller", "pipeline"):
        email = contract["service_accounts"][alias]
        member = f"serviceAccount:{email}"
        for role in ("roles/cloudsql.client", "roles/cloudsql.instanceUser"):
            expected_fragment = (
                f"[dry-run] gcloud projects add-iam-policy-binding {contract['project_id']} "
                f"--member={member} --role={role} --condition=^|^"
            )
            assert expected_fragment in out, f"missing dry-run binding for {alias}/{role}"
        assert f"title={cs['condition']['title']}" in out
        assert cs["condition"]["expression"] in out
        assert f"[dry-run] verify cloudsql_iam_bindings readback: {alias} ({member})" in out
        assert f"[dry-run] verify forbidden_project_roles absent: {alias} ({member})" in out
        for forbidden_role in ("roles/cloudsql.admin", "roles/cloudsql.editor", "roles/editor", "roles/owner"):
            assert forbidden_role in out

    # board#217: cutover script grants secretAccessor for stockvision-monitoring-controller-read-token to controller ONLY.
    controller_member = f"serviceAccount:{contract['service_accounts']['controller']}"
    expected_read_token_grant = (
        f"[dry-run] gcloud secrets add-iam-policy-binding stockvision-monitoring-controller-read-token "
        f"--project={contract['project_id']} --member={controller_member} "
        f"--role=roles/secretmanager.secretAccessor --quiet"
    )
    assert expected_read_token_grant in out
    assert out.count("stockvision-monitoring-controller-read-token") == 1

    # Also verify -Apply readback enforcement (pass, missing conditional binding, and forbidden role violation)
    # using a local fake gcloud shim and minimal temp contract (zero GCP network calls).
    minimal_contract = {
        "schema_version": 1,
        "project_id": "test-proj-000",
        "region": "asia-east1",
        "bucket": "test-bucket",
        "service_accounts": {
            "controller": "ctl@test-proj-000.iam.gserviceaccount.com",
            "pipeline": "pipe@test-proj-000.iam.gserviceaccount.com",
            "scaler": "scaler@test-proj-000.iam.gserviceaccount.com",
        },
        "custom_roles": {},
        "project_roles": {},
        "cloudsql_iam_bindings": {
            "instance": "stockvision-pg-formal",
            "roles": ["roles/cloudsql.client", "roles/cloudsql.instanceUser"],
            "condition": {
                "title": "stockvision-pg-formal-only",
                "description": "Limit access (SPEC §3.9, S-B/S-H)",
                "expression": 'resource.name == "projects/test-proj-000/instances/stockvision-pg-formal"',
            },
            "service_accounts": ["controller", "pipeline"],
        },
        "forbidden_project_roles": {
            "controller": ["roles/cloudsql.admin", "roles/editor"],
            "pipeline": ["roles/cloudsql.admin", "roles/editor"],
        },
        "secret_access": {},
        "bucket_object_admin": [],
        "artifact_registry_readers": {},
        "job_invokers": {},
        "job_override_invokers": {},
        "scheduler_oauth_callers": {},
        "service_invokers": {},
        "scaler_targets": [],
        "services": {},
        "jobs": {},
    }
    contract_file = tmp_path / "contract.json"
    contract_file.write_text(json.dumps(minimal_contract), encoding="utf-8")

    policy_file = tmp_path / "policy.json"
    log_file = tmp_path / "gcloud.log"
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_gcloud = fake_bin / "gcloud"
    fake_gcloud.write_text(
        "#!/usr/bin/env bash\n"
        'printf "%s\\n" "$*" >> "$FAKE_GCLOUD_LOG"\n'
        'if [ "$1" = "projects" ] && [ "$2" = "get-iam-policy" ]; then\n'
        '  cat "$FAKE_POLICY_JSON"\n'
        "  exit 0\n"
        "fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    fake_gcloud.chmod(fake_gcloud.stat().st_mode | stat.S_IXUSR)

    env = dict(os.environ)
    env["PATH"] = f"{fake_bin}{os.pathsep}{env.get('PATH', '')}"
    env["FAKE_POLICY_JSON"] = str(policy_file)
    env["FAKE_GCLOUD_LOG"] = str(log_file)
    env["NO_COLOR"] = "1"

    import re

    def _clean_pwsh_output(proc: subprocess.CompletedProcess[str]) -> str:
        combined = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", proc.stdout + " " + proc.stderr)
        return " ".join(combined.replace("|", " ").split())

    cond = minimal_contract["cloudsql_iam_bindings"]["condition"]
    members = [
        "serviceAccount:ctl@test-proj-000.iam.gserviceaccount.com",
        "serviceAccount:pipe@test-proj-000.iam.gserviceaccount.com",
    ]
    good_policy = {
        "bindings": [
            {"role": "roles/cloudsql.client", "members": members, "condition": cond},
            {"role": "roles/cloudsql.instanceUser", "members": members, "condition": cond},
        ]
    }
    policy_file.write_text(json.dumps(good_policy), encoding="utf-8")
    ok_res = subprocess.run(
        [pwsh, "-NoProfile", "-File", str(script_path), "-ContractPath", str(contract_file), "-Apply"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert ok_res.returncode == 0, f"expected -Apply pass: stdout={ok_res.stdout}\nstderr={ok_res.stderr}"
    assert "[iam-readback] verified Cloud SQL conditional bindings and zero forbidden_project_roles" in _clean_pwsh_output(ok_res)
    logged = log_file.read_text(encoding="utf-8")
    assert "projects add-iam-policy-binding test-proj-000 --member=serviceAccount:ctl@test-proj-000.iam.gserviceaccount.com --role=roles/cloudsql.client" in logged
    assert "projects add-iam-policy-binding test-proj-000 --member=serviceAccount:pipe@test-proj-000.iam.gserviceaccount.com --role=roles/cloudsql.instanceUser" in logged

    # Fail closed if a conditional Cloud SQL binding is missing on readback.
    missing_policy = {
        "bindings": [
            {"role": "roles/cloudsql.client", "members": members, "condition": cond},
            {"role": "roles/cloudsql.instanceUser", "members": [members[0]], "condition": cond},
        ]
    }
    policy_file.write_text(json.dumps(missing_policy), encoding="utf-8")
    miss_res = subprocess.run(
        [pwsh, "-NoProfile", "-File", str(script_path), "-ContractPath", str(contract_file), "-Apply"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert miss_res.returncode != 0
    assert "missing conditional Cloud SQL binding" in _clean_pwsh_output(miss_res)

    # Fail closed if any SA holds a forbidden project role.
    forbidden_policy = {
        "bindings": good_policy["bindings"] + [
            {"role": "roles/cloudsql.admin", "members": [members[0]]},
        ]
    }
    policy_file.write_text(json.dumps(forbidden_policy), encoding="utf-8")
    forb_res = subprocess.run(
        [pwsh, "-NoProfile", "-File", str(script_path), "-ContractPath", str(contract_file), "-Apply"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert forb_res.returncode != 0
    assert "forbidden_project_roles violation" in _clean_pwsh_output(forb_res)
