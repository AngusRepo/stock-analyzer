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

CLOUD_RUN_MUTATION_CMD_RE = re.compile(
    r"\bgcloud\s+run\s+(?:deploy|services\s+(?:deploy|update)|jobs\s+(?:update|create))(?=\s)"
)

SECRET_BINDING_VARS = (
    "SERVICE_SECRET_BINDINGS",
    "RUN_SECRET_BINDINGS",
    "S12_STRUCTURE_SECRET_BINDINGS",
    "BACKTEST_RESEARCH_SECRET_BINDINGS",
    "STRATEGY_MINING_SECRET_BINDINGS",
)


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


def test_deploy_ml_controller_has_zero_update_secrets() -> None:
    script = DEPLOY_SCRIPT.read_text(encoding="utf-8")
    assert "--update-secrets" not in script


def test_every_cloud_run_deploy_update_and_create_passes_set_secrets() -> None:
    script = DEPLOY_SCRIPT.read_text(encoding="utf-8")
    commands = _extract_cloud_run_mutation_commands(script)

    # 1 service deploy + 10 job updates + 9 job creates.
    assert len(commands) == 20, f"unexpected Cloud Run deploy/update/create count: {len(commands)}"
    for line_no, cmd in commands:
        assert "--set-secrets=" in cmd, f"line {line_no} missing --set-secrets=: {cmd}"
        assert "--update-secrets" not in cmd, f"line {line_no} must not use --update-secrets: {cmd}"
        # Keep --set-secrets decoupled from --remove-volume (aligned with #584 SDK ordering guard).
        assert "--remove-volume" not in cmd, f"line {line_no} must not combine --set-secrets with --remove-volume"


def test_secret_bindings_exclude_all_broker_credentials() -> None:
    script = DEPLOY_SCRIPT.read_text(encoding="utf-8")

    binding_decl_lines = [
        line
        for line in script.splitlines()
        if re.match(r"^[A-Z0-9_]*SECRET_BINDINGS=", line.strip())
    ]
    assert len(binding_decl_lines) >= len(SECRET_BINDING_VARS)
    for line in binding_decl_lines:
        for forbidden in BROKER_SECRET_FORBIDDEN_TOKENS:
            assert forbidden not in line, f"forbidden broker token {forbidden!r} in declaration: {line}"

    rendered = _render_secret_bindings(script)
    assert set(rendered.keys()) == set(SECRET_BINDING_VARS)
    for var_name, binding_csv in rendered.items():
        entries = [entry for entry in binding_csv.split(",") if entry]
        assert entries, f"{var_name} rendered empty"
        for forbidden in BROKER_SECRET_FORBIDDEN_TOKENS:
            assert forbidden not in binding_csv, f"forbidden broker token {forbidden!r} in {var_name}"
        assert not any(entry.startswith("SHIOAJI_") for entry in entries), f"SHIOAJI_* env in {var_name}"


def test_service_secret_bindings_preserve_live_relay_tokens() -> None:
    script = DEPLOY_SCRIPT.read_text(encoding="utf-8")
    rendered = _render_secret_bindings(script)

    svc_entries = set(rendered["SERVICE_SECRET_BINDINGS"].split(","))
    assert "PROXY_SERVICE_TOKEN=stockvision-shioaji-proxy-service-token:latest" in svc_entries
    assert (
        "EXECUTION_GATEWAY_SERVICE_TOKEN=stockvision-execution-gateway-service-token:latest"
        in svc_entries
    )

    s12_entries = set(rendered["S12_STRUCTURE_SECRET_BINDINGS"].split(","))
    assert "PROXY_SERVICE_TOKEN=stockvision-shioaji-proxy-service-token:latest" in s12_entries

    contract = json.loads(IDENTITIES_CONTRACT.read_text(encoding="utf-8"))
    controller_secrets = set(contract["secret_access"]["controller"])
    assert "stockvision-shioaji-proxy-service-token" in controller_secrets
    assert "stockvision-execution-gateway-service-token" in controller_secrets

    assert 'require_nonempty "PROXY_SERVICE_TOKEN_SECRET"' in script
    assert 'require_nonempty "EXECUTION_GATEWAY_SERVICE_TOKEN_SECRET"' in script


def test_deploy_ml_controller_bash_syntax_is_valid() -> None:
    assert BASH is not None, "bash executable not found"
    proc = subprocess.run(
        [BASH, "-n", str(DEPLOY_SCRIPT)],
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, f"bash -n failed: {proc.stderr}"
    assert proc.stderr == ""
