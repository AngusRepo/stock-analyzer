"""Static contract tests for scripts/gcp_billing_guardrails.ps1."""
import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "gcp_billing_guardrails.ps1"


def _read_script() -> str:
    return SCRIPT_PATH.read_text(encoding="utf-8")


def _extract_wrapper_and_rest(script: str) -> tuple[str, str]:
    match = re.search(
        r"function Invoke-ExternalTool\s*\{.*?\n\}",
        script,
        flags=re.S,
    )
    assert match is not None, "Invoke-ExternalTool wrapper function not found"
    wrapper = match.group(0)
    rest = script[: match.start()] + script[match.end() :]
    return wrapper, rest


def test_mode_and_action_parameters_are_mandatory_without_sensitive_defaults() -> None:
    script = _read_script()
    param_match = re.search(r"param\((.*?)\n\)", script, flags=re.S)
    assert param_match is not None
    param_block = param_match.group(1)

    assert re.search(
        r"\[Parameter\(Mandatory\s*=\s*\$true\)\]\s*"
        r"\[ValidateSet\('DryRun',\s*'Evidence',\s*'Apply'\)\]\s*"
        r"\[string\]\$Mode\b(?!\s*=)",
        param_block,
        flags=re.S,
    )
    assert re.search(
        r"\[Parameter\(Mandatory\s*=\s*\$true\)\]\s*"
        r"\[ValidateSet\('Budget',\s*'ApiEvidence',\s*'DisableApis'\)\]\s*"
        r"\[string\]\$Action\b(?!\s*=)",
        param_block,
        flags=re.S,
    )
    # Amount, BillingAccount, Project, Currency, CreditTreatment, BillingExportTable must have no defaults.
    for param_name in (
        "Project",
        "BillingAccount",
        "Amount",
        "Currency",
        "CreditTreatment",
        "BillingExportTable",
        "Services",
    ):
        assert re.search(rf"\${param_name}\b", param_block), f"missing -{param_name}"
        assert not re.search(rf"\${param_name}\s*=", param_block), f"-{param_name} must not have a default value"


def test_forbids_force_flag_and_pubsub_and_account_literals() -> None:
    script = _read_script()
    assert "--force" not in script
    assert "pubsub" not in script.lower()
    assert not re.search(r"[0-9A-F]{6}-[0-9A-F]{6}-[0-9A-F]{6}", script, flags=re.I)
    assert ("gs" + "://") not in script.lower()


def test_budget_thresholds_are_exactly_three_current_spend_rules() -> None:
    script = _read_script()
    rules = re.findall(r"--threshold-rule=[^\s'\"]+", script)
    assert rules == [
        "--threshold-rule=percent=0.5,basis=current-spend",
        "--threshold-rule=percent=0.9,basis=current-spend",
        "--threshold-rule=percent=1.0,basis=current-spend",
    ]


def test_disable_apis_allowlist_is_exact_four_plus_stitch_regex() -> None:
    script = _read_script()
    allowlist_match = re.search(r"\$AllowedExactServices\s*=\s*@\((.*?)\)", script, flags=re.S)
    assert allowlist_match is not None
    services = re.findall(r"'([^']+)'", allowlist_match.group(1))
    assert services == [
        "ondemandscanning.googleapis.com",
        "dataplex.googleapis.com",
        "dataform.googleapis.com",
        "analyticshub.googleapis.com",
    ]
    assert "$AllowedStitchPattern = '^stitch[a-z0-9-]*\\.googleapis\\.com$'" in script
    assert "Resolve-AllowedServices -CandidateServices $Services" in script


def test_all_external_calls_route_through_single_dryrun_guarded_wrapper() -> None:
    script = _read_script()
    wrapper, rest = _extract_wrapper_and_rest(script)

    # DryRun early return must precede every external invocation inside Invoke-ExternalTool.
    dryrun_idx = wrapper.index("if ($Mode -eq 'DryRun')")
    return_idx = wrapper.index("return", dryrun_idx)
    gcloud_idx = wrapper.index("& gcloud")
    bq_idx = wrapper.index("& bq")
    rest_idx = wrapper.index("Invoke-RestMethod")
    assert dryrun_idx < return_idx < gcloud_idx
    assert return_idx < bq_idx
    assert return_idx < rest_idx

    # No direct external invocations may exist outside Invoke-ExternalTool.
    assert "& gcloud" not in rest
    assert "& bq" not in rest
    assert "Invoke-RestMethod" not in rest
    assert "curl " not in script.lower()
    assert "Remove-Variable -Name accessToken" in script
    assert "$ErrorActionPreference = 'Stop'" in script
