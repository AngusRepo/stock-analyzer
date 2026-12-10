from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "broker_secret_binding_readback.py"

LITERAL_SENTINEL = "FAKE_LITERAL_SECRET_DO_NOT_LEAK_9f8e7d6c"
CERT_PATH_SENTINEL = "/secrets/shioaji/cert.pfx"


def _make_broker_container_spec() -> dict:
    return {
        "image": "asia-east1-docker.pkg.dev/example/repo/ml-controller@sha256:deadbeef",
        "env": [
            {
                "name": "SHIOAJI_API_KEY",
                "valueFrom": {"secretKeyRef": {"name": "stockvision-finlab-exec-shioaji-api-key", "key": "latest"}},
            },
            {
                "name": "SHIOAJI_SECRET_KEY",
                "valueFrom": {"secretKeyRef": {"name": "stockvision-finlab-exec-shioaji-secret-key", "key": "latest"}},
            },
            {
                "name": "SHIOAJI_ACCOUNT_ID",
                "valueFrom": {"secretKeyRef": {"name": "stockvision-finlab-exec-shioaji-account-id", "key": "latest"}},
            },
            {
                "name": "SHIOAJI_CERT_PERSON_ID",
                "valueFrom": {
                    "secretKeyRef": {"name": "stockvision-finlab-exec-shioaji-cert-person-id", "key": "latest"}
                },
            },
            {
                "name": "SHIOAJI_CERT_PASSWORD",
                "valueFrom": {
                    "secretKeyRef": {"name": "stockvision-finlab-exec-shioaji-cert-password", "key": "latest"}
                },
            },
            {
                "name": "PROXY_SERVICE_TOKEN",
                "valueFrom": {"secretKeyRef": {"name": "stockvision-shioaji-proxy-service-token", "key": "latest"}},
            },
            {
                "name": "EXECUTION_GATEWAY_SERVICE_TOKEN",
                "valueFrom": {
                    "secretKeyRef": {"name": "stockvision-execution-gateway-service-token", "key": "latest"}
                },
            },
            {"name": "SHIOAJI_CERT_PATH", "value": CERT_PATH_SENTINEL},
            {"name": "PLAIN_LITERAL_ENV", "value": LITERAL_SENTINEL},
        ],
        "volumeMounts": [
            {
                "mountPath": "/secrets/shioaji",
                "name": "stockvision-finlab-exec-shioaji-cert-pfx-bec-col",
            }
        ],
    }


def _make_volumes_spec() -> list[dict]:
    return [
        {
            "name": "stockvision-finlab-exec-shioaji-cert-pfx-wun-fib",
            "secret": {
                "secretName": "stockvision-finlab-exec-shioaji-cert-pfx",
                "items": [{"key": "latest", "path": "cert.pfx"}],
            },
        },
        {
            "name": "stockvision-finlab-exec-shioaji-cert-pfx-bec-col",
            "secret": {
                "secretName": "stockvision-finlab-exec-shioaji-cert-pfx",
                "items": [{"key": "latest", "path": "cert.pfx"}],
            },
        },
    ]


def _service_fixture() -> dict:
    return {
        "apiVersion": "serving.knative.dev/v1",
        "kind": "Service",
        "metadata": {"name": "ml-controller"},
        "spec": {
            "template": {
                "spec": {
                    "serviceAccountName": "stockvision-ml-controller@example.iam.gserviceaccount.com",
                    "containers": [_make_broker_container_spec()],
                    "volumes": _make_volumes_spec(),
                }
            }
        },
    }


def _job_fixture() -> dict:
    return {
        "apiVersion": "run.googleapis.com/v1",
        "kind": "Job",
        "metadata": {"name": "pipeline-v2"},
        "spec": {
            "template": {
                "spec": {
                    "template": {
                        "spec": {
                            "serviceAccountName": "stockvision-pipeline@example.iam.gserviceaccount.com",
                            "containers": [_make_broker_container_spec()],
                            "volumes": _make_volumes_spec(),
                        }
                    }
                }
            }
        },
    }


def _run_tool(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT_PATH), *args],
        check=True,
        capture_output=True,
        text=True,
    )


def test_readback_summary_counts_names_and_never_leaks_literals(tmp_path: Path) -> None:
    svc_path = tmp_path / "service.json"
    job_path = tmp_path / "job.json"
    svc_path.write_text(json.dumps(_service_fixture()), encoding="utf-8")
    job_path.write_text(json.dumps(_job_fixture()), encoding="utf-8")

    # 1) JSON summary mode
    res_json = _run_tool("--input", str(svc_path), "--input", str(job_path), "--json")
    assert LITERAL_SENTINEL not in res_json.stdout
    assert LITERAL_SENTINEL not in res_json.stderr

    summaries = json.loads(res_json.stdout)
    assert len(summaries) == 2

    by_name = {item["resource"]: item for item in summaries}
    assert set(by_name) == {"ml-controller", "pipeline-v2"}
    assert by_name["ml-controller"]["kind"] == "service"
    assert by_name["pipeline-v2"]["kind"] == "job"

    for name in ("ml-controller", "pipeline-v2"):
        item = by_name[name]
        counts = item["counts"]
        assert counts["total_secret_envs"] == 7
        assert counts["broker_secret_envs"] == 5
        assert counts["total_secret_volumes"] == 2
        assert counts["broker_secret_volumes"] == 2
        assert counts["cert_pfx_volumes"] == 2
        assert counts["broker_secret_total_refs"] == 7
        assert item["shioaji_cert_path_present"] is True
        assert item["relay_tokens_present"] == {
            "PROXY_SERVICE_TOKEN": True,
            "EXECUTION_GATEWAY_SERVICE_TOKEN": True,
        }
        assert set(item["broker_findings"]["all_cert_pfx_volumes"]) == {
            "stockvision-finlab-exec-shioaji-cert-pfx-wun-fib",
            "stockvision-finlab-exec-shioaji-cert-pfx-bec-col",
        }
        assert item["broker_findings"]["orphan_cert_pfx_volumes"] == [
            "stockvision-finlab-exec-shioaji-cert-pfx-wun-fib"
        ]
        assert item["broker_findings"]["mounted_cert_pfx_volumes"] == [
            "stockvision-finlab-exec-shioaji-cert-pfx-bec-col"
        ]

    # 2) Text report mode
    res_text = _run_tool("--input", str(svc_path), "--input", str(job_path))
    assert LITERAL_SENTINEL not in res_text.stdout
    assert LITERAL_SENTINEL not in res_text.stderr
    assert "ml-controller" in res_text.stdout
    assert "pipeline-v2" in res_text.stdout
    assert "cert_pfx_volumes=2" in res_text.stdout


def test_plan_emits_only_point_removal_flags_and_never_leaks_literals(tmp_path: Path) -> None:
    svc_path = tmp_path / "service.json"
    job_path = tmp_path / "job.json"
    svc_path.write_text(json.dumps(_service_fixture()), encoding="utf-8")
    job_path.write_text(json.dumps(_job_fixture()), encoding="utf-8")

    res = _run_tool("--input", str(svc_path), "--input", str(job_path), "--plan", "--tag-date", "20261212")
    out = res.stdout
    assert LITERAL_SENTINEL not in out
    assert LITERAL_SENTINEL not in res.stderr

    # Must contain all 6 secret keys (5 env + 1 cert mount), SHIOAJI_CERT_PATH, and both volume names.
    for expected in (
        "gcloud run services update ml-controller",
        "gcloud run jobs update pipeline-v2",
        "--no-traffic --tag=credstrip-20261212",
        "--remove-secrets=",
        "SHIOAJI_API_KEY",
        "SHIOAJI_SECRET_KEY",
        "SHIOAJI_ACCOUNT_ID",
        "SHIOAJI_CERT_PERSON_ID",
        "SHIOAJI_CERT_PASSWORD",
        "/secrets/shioaji/cert.pfx",
        "--remove-env-vars=SHIOAJI_CERT_PATH",
        "--remove-volume=stockvision-finlab-exec-shioaji-cert-pfx-wun-fib",
        "--remove-volume=stockvision-finlab-exec-shioaji-cert-pfx-bec-col",
    ):
        assert expected in out

    # Must NEVER emit overwrite/clear/replace flags or touch relay tokens.
    for forbidden in (
        "--set-secrets",
        "--clear-",
        "replace",
        "PROXY_SERVICE_TOKEN",
        "EXECUTION_GATEWAY_SERVICE_TOKEN",
    ):
        assert forbidden not in out

    # Step 1 active command must NOT pass the mounted volume alongside --remove-secrets (gcloud SDK ordering safety).
    active_cmds = [line for line in out.splitlines() if line.startswith("gcloud ")]
    assert len(active_cmds) == 2
    for cmd in active_cmds:
        assert "--remove-volume=stockvision-finlab-exec-shioaji-cert-pfx-wun-fib" in cmd
        assert "--remove-volume=stockvision-finlab-exec-shioaji-cert-pfx-bec-col" not in cmd


def test_plan_skips_execution_gateway(tmp_path: Path) -> None:
    gw = _service_fixture()
    gw["metadata"]["name"] = "stockvision-execution-gateway"
    gw_path = tmp_path / "gateway.json"
    gw_path.write_text(json.dumps(gw), encoding="utf-8")

    res = _run_tool("--input", str(gw_path), "--plan")
    assert "SKIP service/stockvision-execution-gateway" in res.stdout
    assert "gcloud run services update" not in res.stdout
    assert LITERAL_SENTINEL not in res.stdout


def test_cert_path_literal_value_is_never_leaked_and_writes_are_refused(tmp_path: Path) -> None:
    import importlib.util
    import pytest

    svc = _service_fixture()
    fake_cert_value = "SENSITIVE_CERT_PATH_LITERAL_VALUE_778899"
    for item in svc["spec"]["template"]["spec"]["containers"][0]["env"]:
        if item["name"] == "SHIOAJI_CERT_PATH":
            item["value"] = fake_cert_value
    svc_path = tmp_path / "service_cert_literal.json"
    svc_path.write_text(json.dumps(svc), encoding="utf-8")

    for mode_args in (("--json",), (), ("--plan",)):
        res = _run_tool("--input", str(svc_path), *mode_args)
        assert fake_cert_value not in res.stdout
        assert fake_cert_value not in res.stderr

    spec = importlib.util.spec_from_file_location("broker_readback", SCRIPT_PATH)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    try:
        spec.loader.exec_module(mod)
        for forbidden_cmd in (
            ["run", "services", "update", "ml-controller"],
            ["run", "services", "replace", "service.yaml"],
            ["secrets", "remove-iam-policy-binding", "x"],
        ):
            with pytest.raises(ValueError, match="Refusing non-read-only"):
                mod._run_gcloud_readonly(forbidden_cmd)
    finally:
        sys.modules.pop(spec.name, None)


def test_plan_rejects_all_flag() -> None:
    proc = subprocess.run(
        [sys.executable, str(SCRIPT_PATH), "--all", "--plan"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 2
    assert "--plan cannot be combined with --all" in proc.stderr
