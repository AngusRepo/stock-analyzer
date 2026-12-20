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
    # deploy_ml_controller.sh binds ML_SERVICE_SECRET from this secret on the controller service.
    assert "stockvision-ml-service-token" in contract["secret_access"]["controller"]


def test_controller_override_role_covers_every_invoked_job() -> None:
    contract = json.loads((ROOT / "infra" / "gcp-runtime-identities.json").read_text(encoding="utf-8"))
    role_id = "stockvisionJobOverrideRunner"

    assert set(contract["job_override_invokers"]["controller"]) == set(contract["job_invokers"]["controller"])
    assert set(contract["job_override_invokers"]["controller"].values()) == {role_id}
    assert set(contract["custom_roles"][role_id]["permissions"]) == {
        "run.jobs.run",
        "run.jobs.runWithOverrides",
    }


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
