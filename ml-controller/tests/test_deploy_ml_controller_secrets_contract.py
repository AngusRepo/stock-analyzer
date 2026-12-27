"""Contract tests for deploy_ml_controller.sh secret binding hygiene (#659 Q2)."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEPLOY_SCRIPT = ROOT / "deploy_ml_controller.sh"
IDENTITIES_CONTRACT = ROOT / "infra" / "gcp-runtime-identities.json"
BASH = shutil.which("bash") if os.name != "nt" else r"C:/Program Files/Git/bin/bash.exe"

BROKER_SECRET_FORBIDDEN_TOKENS = (
    "SHIOAJI_API_KEY",
    "SHIOAJI_SECRET_KEY",
    "SHIOAJI_ACCOUNT_ID",
    "SHIOAJI_CERT_PERSON_ID",
    "SHIOAJI_CERT_PASSWORD",
    "cert.pfx",
    "finlab-exec-shioaji",
)

# Retired/pruned secrets from #626 (PR #575, Wei 12/11 AQ): must never be re-added to deploy bindings.
RETIRED_OR_UNBOUND_JOB_SECRETS = (
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "GITHUB_TOKEN",
    "stockvision-anthropic-api-key",
    "stockvision-gemini-api-key",
    "stockvision-ml-service-secret",
)

CLOUD_RUN_MUTATION_CMD_RE = re.compile(
    r"\bgcloud\s+run\s+(?:deploy|services\s+(?:deploy|update)|jobs\s+(?:update|create))(?=\s)"
)
CLOUD_RUN_TARGET_RE = re.compile(
    r"\bgcloud\s+run\s+(deploy|services\s+deploy|services\s+update|jobs\s+update|jobs\s+create)\s+\"?(\$[A-Z0-9_]+)\"?"
)
SET_SECRETS_VAR_RE = re.compile(r'--set-secrets="?\$([A-Z0-9_]+)"?')

SECRET_BINDING_VARS = (
    "SERVICE_SECRET_BINDINGS",
    "RUN_SECRET_BINDINGS",
    "S12_STRUCTURE_SECRET_BINDINGS",
    "BACKTEST_RESEARCH_SECRET_BINDINGS",
    "STRATEGY_MINING_SECRET_BINDINGS",
)

EXPECTED_BINDING_MAPS: dict[str, dict[str, str]] = {
    "RUN_SECRET_BINDINGS": {
        "CF_API_TOKEN": "stockvision-cf-api-token:latest",
        "CF_WORKERS_AI_API_TOKEN": "stockvision-workers-ai-token:latest",
        "FINLAB_API_KEY": "finlab-api-key:latest",
        "FINLAB_REFRESH_TOKEN": "finlab-refresh-token:latest",
        "FINLAB_SESSION_ID": "finlab-session-id:latest",
        "ML_CONTROLLER_SECRET": "stockvision-ml-controller-secret:latest",
        "MODAL_TOKEN_ID": "stockvision-modal-token-id:latest",
        "MODAL_TOKEN_SECRET": "stockvision-modal-token-secret:latest",
        "PG_MIRROR_HMAC_KEY": "stockvision-pg-mirror-hmac-key:latest",
        "STOCKVISION_AUTH_TOKEN": "stockvision-stockvision-auth-token:latest",
    },
    "SERVICE_SECRET_BINDINGS": {
        "CF_API_TOKEN": "stockvision-cf-api-token:latest",
        "CF_WORKERS_AI_API_TOKEN": "stockvision-workers-ai-token:latest",
        "EXECUTION_GATEWAY_SERVICE_TOKEN": "stockvision-execution-gateway-service-token:3",
        "FINLAB_API_KEY": "finlab-api-key:latest",
        "FINLAB_REFRESH_TOKEN": "finlab-refresh-token:latest",
        "FINLAB_SESSION_ID": "finlab-session-id:latest",
        "ML_CONTROLLER_SECRET": "stockvision-ml-controller-secret:latest",
        "ML_SERVICE_SECRET": "stockvision-ml-service-token:latest",
        "MONITORING_CONTROLLER_READ_TOKEN": "stockvision-monitoring-controller-read-token:latest",
        "MODAL_TOKEN_ID": "stockvision-modal-token-id:latest",
        "MODAL_TOKEN_SECRET": "stockvision-modal-token-secret:latest",
        "PG_MIRROR_HMAC_KEY": "stockvision-pg-mirror-hmac-key:latest",
        "PROXY_SERVICE_TOKEN": "stockvision-shioaji-proxy-service-token:latest",
        "RETRAIN_CALLBACK_TOKEN": "stockvision-retrain-callback-token:latest",
        "STOCKVISION_AUTH_TOKEN": "stockvision-stockvision-auth-token:latest",
    },
    "S12_STRUCTURE_SECRET_BINDINGS": {
        "CF_API_TOKEN": "stockvision-cf-api-token:latest",
        "PG_MIRROR_HMAC_KEY": "stockvision-pg-mirror-hmac-key:latest",
        "PROXY_SERVICE_TOKEN": "stockvision-shioaji-proxy-service-token:latest",
        "STOCKVISION_AUTH_TOKEN": "stockvision-stockvision-auth-token:latest",
    },
    "BACKTEST_RESEARCH_SECRET_BINDINGS": {
        "CF_API_TOKEN": "stockvision-cf-api-token:latest",
        "STOCKVISION_AUTH_TOKEN": "stockvision-stockvision-auth-token:latest",
    },
    "STRATEGY_MINING_SECRET_BINDINGS": {
        "FINLAB_API_KEY": "finlab-api-key:latest",
        "FINLAB_REFRESH_TOKEN": "finlab-refresh-token:latest",
        "FINLAB_SESSION_ID": "finlab-session-id:latest",
        "STRATEGY_MINING_CALLBACK_TOKEN": "stockvision-strategy-mining-callback-token:latest",
    },
}

EXPECTED_COMMAND_BINDING_MAP: dict[tuple[str, str], str] = {
    ("deploy", "$SERVICE"): "SERVICE_SECRET_BINDINGS",
    ("jobs update", "$JOB"): "RUN_SECRET_BINDINGS",
    ("jobs update", "$VERIFY_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs create", "$VERIFY_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs update", "$SCREENER_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs create", "$SCREENER_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs update", "$S12_STRUCTURE_JOB_NAME"): "S12_STRUCTURE_SECRET_BINDINGS",
    ("jobs create", "$S12_STRUCTURE_JOB_NAME"): "S12_STRUCTURE_SECRET_BINDINGS",
    ("jobs update", "$OPTUNA_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs create", "$OPTUNA_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs update", "$BACKTEST_RESEARCH_JOB_NAME"): "BACKTEST_RESEARCH_SECRET_BINDINGS",
    ("jobs create", "$BACKTEST_RESEARCH_JOB_NAME"): "BACKTEST_RESEARCH_SECRET_BINDINGS",
    ("jobs update", "$STRATEGY_MINING_JOB_NAME"): "STRATEGY_MINING_SECRET_BINDINGS",
    ("jobs create", "$STRATEGY_MINING_JOB_NAME"): "STRATEGY_MINING_SECRET_BINDINGS",
    ("jobs update", "$OOF_MATERIALIZE_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs create", "$OOF_MATERIALIZE_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs update", "$L4_DISTRIBUTION_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs create", "$L4_DISTRIBUTION_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs update", "$DATASET_SNAPSHOT_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs create", "$DATASET_SNAPSHOT_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs update", "$R33_AUTO_PROMOTION_JOB_NAME"): "RUN_SECRET_BINDINGS",
    ("jobs create", "$R33_AUTO_PROMOTION_JOB_NAME"): "RUN_SECRET_BINDINGS",
}


def _extract_cloud_run_mutation_commands(script_text: str) -> list[tuple[int, str]]:
    """Return (start_line, joined_command) for every gcloud run deploy/update/create call."""
    lines = script_text.splitlines()
    commands: list[tuple[int, str]] = []
    idx = 0
    while idx < len(lines):
        stripped = lines[idx].strip()
        if not stripped.startswith("#") and CLOUD_RUN_MUTATION_CMD_RE.search(stripped):
            start_line = idx + 1
            parts = [stripped]
            while lines[idx].rstrip().endswith("\\") and idx + 1 < len(lines):
                idx += 1
                parts.append(lines[idx].strip())
            commands.append((start_line, " ".join(parts)))
        idx += 1
    return commands


def _render_secret_bindings(script_text: str) -> dict[str, str]:
    """Evaluate deploy_ml_controller.sh variable declarations without calling gcloud."""
    assert BASH is not None, "bash executable not found"
    var_block_lines: list[str] = []
    for line in script_text.splitlines():
        if line.startswith("gcloud_runtime_env_vars()"):
            break
        var_block_lines.append(line)

    printf_lines = [f'printf "{name}=%s\\n" "${name}"' for name in SECRET_BINDING_VARS]
    render_script = "\n".join(var_block_lines + printf_lines) + "\n"
    proc = subprocess.run(
        [BASH, "-euo", "pipefail", "-c", render_script],
        check=True,
        capture_output=True,
        text=True,
    )
    rendered: dict[str, str] = {}
    for line in proc.stdout.strip().splitlines():
        key, value = line.split("=", 1)
        rendered[key] = value
    return rendered


def _parse_binding_csv(binding_csv: str) -> dict[str, str]:
    entries = [entry for entry in binding_csv.split(",") if entry]
    parsed: dict[str, str] = {}
    for entry in entries:
        env_name, secret_ref = entry.split("=", 1)
        assert env_name not in parsed, f"duplicate secret env binding: {env_name}"
        parsed[env_name] = secret_ref
    return parsed


def test_deploy_ml_controller_has_zero_update_secrets() -> None:
    script = DEPLOY_SCRIPT.read_text(encoding="utf-8")
    assert "--update-secrets" not in script


def test_every_cloud_run_deploy_update_and_create_passes_set_secrets() -> None:
    script = DEPLOY_SCRIPT.read_text(encoding="utf-8")
    commands = _extract_cloud_run_mutation_commands(script)

    # 1 service deploy + 11 job updates + 10 job creates across all 12 resources.
    assert len(commands) == 22, f"unexpected Cloud Run deploy/update/create count: {len(commands)}"
    observed_bindings: dict[tuple[str, str], str] = {}
    for line_no, cmd in commands:
        assert "--set-secrets=" in cmd, f"line {line_no} missing --set-secrets=: {cmd}"
        assert "--update-secrets" not in cmd, f"line {line_no} must not use --update-secrets: {cmd}"
        # Keep --set-secrets decoupled from --remove-volume (aligned with #584 SDK ordering guard).
        assert "--remove-volume" not in cmd, f"line {line_no} must not combine --set-secrets with --remove-volume"

        target_match = CLOUD_RUN_TARGET_RE.search(cmd)
        secret_match = SET_SECRETS_VAR_RE.search(cmd)
        assert target_match is not None, f"line {line_no} could not parse gcloud target: {cmd}"
        assert secret_match is not None, f"line {line_no} could not parse --set-secrets var: {cmd}"
        key = (" ".join(target_match.group(1).split()), target_match.group(2))
        assert key not in observed_bindings, f"duplicate command for {key} at line {line_no}"
        observed_bindings[key] = secret_match.group(1)

    assert observed_bindings == EXPECTED_COMMAND_BINDING_MAP


def test_secret_bindings_match_exact_expected_sets_and_exclude_broker_or_retired_secrets() -> None:
    script = DEPLOY_SCRIPT.read_text(encoding="utf-8")

    binding_decl_lines = [
        line
        for line in script.splitlines()
        if re.match(r"^[A-Z0-9_]*SECRET_BINDINGS=", line.strip())
    ]
    assert len(binding_decl_lines) >= len(SECRET_BINDING_VARS)
    for line in binding_decl_lines:
        for forbidden in BROKER_SECRET_FORBIDDEN_TOKENS + RETIRED_OR_UNBOUND_JOB_SECRETS:
            assert forbidden not in line, f"forbidden secret token {forbidden!r} in declaration: {line}"

    rendered = _render_secret_bindings(script)
    assert set(rendered.keys()) == set(EXPECTED_BINDING_MAPS.keys())
    for var_name, expected_map in EXPECTED_BINDING_MAPS.items():
        binding_csv = rendered[var_name]
        for forbidden in BROKER_SECRET_FORBIDDEN_TOKENS + RETIRED_OR_UNBOUND_JOB_SECRETS:
            assert forbidden not in binding_csv, f"forbidden secret token {forbidden!r} in {var_name}"
        actual_map = _parse_binding_csv(binding_csv)
        assert not any(env_name.startswith("SHIOAJI_") for env_name in actual_map), f"SHIOAJI_* env in {var_name}"
        assert actual_map == expected_map, f"{var_name} drift: {actual_map!r} != {expected_map!r}"


def test_service_secret_bindings_preserve_live_relay_tokens_and_gateway_version_pin() -> None:
    script = DEPLOY_SCRIPT.read_text(encoding="utf-8")
    rendered = _render_secret_bindings(script)

    svc_map = _parse_binding_csv(rendered["SERVICE_SECRET_BINDINGS"])
    assert svc_map["PROXY_SERVICE_TOKEN"] == "stockvision-shioaji-proxy-service-token:latest"
    assert svc_map["EXECUTION_GATEWAY_SERVICE_TOKEN"] == "stockvision-execution-gateway-service-token:3"
    assert svc_map["ML_SERVICE_SECRET"] == "stockvision-ml-service-token:latest"

    s12_map = _parse_binding_csv(rendered["S12_STRUCTURE_SECRET_BINDINGS"])
    assert s12_map["PROXY_SERVICE_TOKEN"] == "stockvision-shioaji-proxy-service-token:latest"

    contract = json.loads(IDENTITIES_CONTRACT.read_text(encoding="utf-8"))
    controller_secrets = set(contract["secret_access"]["controller"])
    assert "stockvision-shioaji-proxy-service-token" in controller_secrets
    assert "stockvision-execution-gateway-service-token" in controller_secrets

    assert 'require_nonempty "PROXY_SERVICE_TOKEN_SECRET"' in script
    assert 'require_nonempty "EXECUTION_GATEWAY_SERVICE_TOKEN_SECRET"' in script
    assert 'require_nonempty "MONITORING_CONTROLLER_READ_TOKEN_SECRET"' in script
    assert 'print_preflight_value "MONITORING_CONTROLLER_READ_TOKEN_SECRET"' in script


def test_monitoring_controller_read_token_is_controller_service_only() -> None:
    """board#217: dedicated /deploy/consistency read token is bound ONLY on controller service, never jobs or Modal."""
    script = DEPLOY_SCRIPT.read_text(encoding="utf-8")
    rendered = _render_secret_bindings(script)

    svc_map = _parse_binding_csv(rendered["SERVICE_SECRET_BINDINGS"])
    assert svc_map["MONITORING_CONTROLLER_READ_TOKEN"] == "stockvision-monitoring-controller-read-token:latest"

    for job_var in (
        "RUN_SECRET_BINDINGS",
        "S12_STRUCTURE_SECRET_BINDINGS",
        "BACKTEST_RESEARCH_SECRET_BINDINGS",
        "STRATEGY_MINING_SECRET_BINDINGS",
    ):
        job_map = _parse_binding_csv(rendered[job_var])
        assert "MONITORING_CONTROLLER_READ_TOKEN" not in job_map, f"must not bind read token on {job_var}"
        assert all(
            "stockvision-monitoring-controller-read-token" not in ref for ref in job_map.values()
        ), f"must not reference read token secret on {job_var}"

    contract = json.loads(IDENTITIES_CONTRACT.read_text(encoding="utf-8"))
    secret_name = "stockvision-monitoring-controller-read-token"
    assert secret_name in contract["secret_access"]["controller"]
    for alias, secrets in contract["secret_access"].items():
        if alias != "controller":
            assert secret_name not in secrets, f"{secret_name} must not be granted to {alias}"


def test_deploy_ml_controller_bash_syntax_is_valid() -> None:
    assert BASH is not None, "bash executable not found"
    proc = subprocess.run(
        [BASH, "-n", str(DEPLOY_SCRIPT)],
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, f"bash -n failed: {proc.stderr}"
    assert proc.stderr == ""


def test_cloudsql_stage1_deploy_wiring_and_modal_isolation() -> None:
    """SPEC §3.9 / §8 S1-3: Cloud SQL instances, PG_CONNECT_MODE, IAM prefix, HMAC secret only on controller/pipeline, never Modal."""
    script = DEPLOY_SCRIPT.read_text(encoding="utf-8")
    assert '--add-cloudsql-instances="$CLOUD_SQL_CONNECTION_NAME"' in script
    assert '--set-cloudsql-instances="$CLOUD_SQL_CONNECTION_NAME"' in script
    assert 'PG_CONNECT_MODE="${PG_CONNECT_MODE:-unix_socket}"' in script
    assert 'PG_AUTH_MODE="${PG_AUTH_MODE:-iam}"' in script
    assert 'PG_SERVICE_IAM_USER_PREFIX=' in script
    assert 'PG_JOB_IAM_USER_PREFIX=' in script
    assert 'envs["CF_D1_OPS_DB_ID"] = os.environ["CF_D1_OPS_DB_ID"]' in script
    assert 'require_nonempty "PG_MIRROR_HMAC_KEY_SECRET"' in script

    # Modal must NEVER receive PG_MIRROR_HMAC_KEY or import pg_mirror.
    modal_dir = ROOT / "ml-service"
    for py_file in sorted(modal_dir.glob("*.py")):
        text = py_file.read_text(encoding="utf-8", errors="replace")
        assert "PG_MIRROR_HMAC_KEY" not in text, f"PG_MIRROR_HMAC_KEY leaked into Modal file {py_file.name}"
        assert "stockvision-pg-mirror-hmac-key" not in text, f"HMAC secret name leaked into Modal file {py_file.name}"
        assert "pg_mirror" not in text, f"pg_mirror imported/referenced in Modal file {py_file.name}"
